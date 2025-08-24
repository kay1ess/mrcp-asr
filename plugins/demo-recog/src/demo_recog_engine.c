/*
 * Copyright 2008-2015 Arsen Chaloyan
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

/* 
 * Mandatory rules concerning plugin implementation.
 * 1. Each plugin MUST implement a plugin/engine creator function
 *    with the exact signature and name (the main entry point)
 *        MRCP_PLUGIN_DECLARE(mrcp_engine_t*) mrcp_plugin_create(apr_pool_t *pool)
 * 2. Each plugin MUST declare its version number
 *        MRCP_PLUGIN_VERSION_DECLARE
 * 3. One and only one response MUST be sent back to the received request.
 * 4. Methods (callbacks) of the MRCP engine channel MUST not block.
 *   (asynchronous response can be sent from the context of other thread)
 * 5. Methods (callbacks) of the MPF engine stream MUST not block.
 */

#include "apr.h"
#include "apr_errno.h"
#include "apr_atomic.h"
#include "apr_file_io.h"
#include "apr_general.h"
#include "apr_pools.h"
#include "apr_queue.h"
#include "apr_strings.h"
#include "apr_thread_mutex.h"
#include "apr_thread_proc.h"
#include "apr_time.h"
#include "apr_uuid.h"
#include "apr_xml.h"
#include "apt.h"
#include "apt_consumer_task.h"
#include "apt_dir_layout.h"
#include "apt_log.h"
#include "apt_pair.h"
#include "apt_pollset.h"
#include "apt_pool.h"
#include "apt_string.h"
#include "apt_text_stream.h"
#include "mpf_activity_detector.h"
#include "mpf_codec_descriptor.h"
#include "mpf_frame.h"
#include "mrcp_engine_types.h"
#include "mrcp_message.h"
#include "mrcp_recog_engine.h"
#include "apr_base64.h"
#include "cJSON.h"
#include "mrcp_recog_resource.h"
#include "mrcp_types.h"
#include <fcntl.h>
#include <netdb.h>
#include <openssl/evp.h>
#include <openssl/hmac.h>
#include <stdio.h>
#include <string.h>
#include <strings.h>
#include <time.h>
#include <stdlib.h>

#include <libwebsockets.h>
#include <unistd.h>

#define RECOG_ENGINE_TASK_NAME "Demo Recog Engine"
#define MAX_QUEUE_SIZE 4096
#define MAX_LWS_WRITE_SIZE 4096

typedef struct demo_recog_engine_t demo_recog_engine_t;
typedef struct demo_recog_channel_t demo_recog_channel_t;
typedef struct demo_recog_msg_t demo_recog_msg_t;
typedef struct demo_recog_conf_t demo_recog_conf_t;
typedef struct ws_connection_t ws_connection_t ;

typedef struct lws_context lws_context;
typedef struct lws_context_creation_info lws_context_creation_info;

/** Declaration of recognizer engine methods */
static apt_bool_t demo_recog_engine_destroy(mrcp_engine_t *engine);
static apt_bool_t demo_recog_engine_open(mrcp_engine_t *engine);
static apt_bool_t demo_recog_engine_close(mrcp_engine_t *engine);
static mrcp_engine_channel_t* demo_recog_engine_channel_create(mrcp_engine_t *engine, apr_pool_t *pool);

static const struct mrcp_engine_method_vtable_t engine_vtable = {
	demo_recog_engine_destroy,
	demo_recog_engine_open,
	demo_recog_engine_close,
	demo_recog_engine_channel_create
};


/** Declaration of recognizer channel methods */
static apt_bool_t demo_recog_channel_destroy(mrcp_engine_channel_t *channel);
static apt_bool_t demo_recog_channel_open(mrcp_engine_channel_t *channel);
static apt_bool_t demo_recog_channel_close(mrcp_engine_channel_t *channel);
static apt_bool_t demo_recog_channel_request_process(mrcp_engine_channel_t *channel, mrcp_message_t *request);

static const struct mrcp_engine_channel_method_vtable_t channel_vtable = {
	demo_recog_channel_destroy,
	demo_recog_channel_open,
	demo_recog_channel_close,
	demo_recog_channel_request_process
};

/** Declaration of recognizer audio stream methods */
static apt_bool_t demo_recog_stream_destroy(mpf_audio_stream_t *stream);
static apt_bool_t demo_recog_stream_open(mpf_audio_stream_t *stream, mpf_codec_t *codec);
static apt_bool_t demo_recog_stream_close(mpf_audio_stream_t *stream);
static apt_bool_t demo_recog_stream_write(mpf_audio_stream_t *stream, const mpf_frame_t *frame);

static apt_bool_t push_result_to_queue(const char* result, int start_time, int end_time, ws_connection_t *connection);
static apt_bool_t push_frame_to_queue(const mpf_frame_t *frame, ws_connection_t *connection);

static apt_bool_t demo_recog_start_of_timers(demo_recog_channel_t *recog_channel);

static int http_callback(struct lws *wsi, enum lws_callback_reasons reason,
                        void *user, void *in, size_t len);
static apt_bool_t send_result_to_callback(const char* text, int start_time, int end_time, ws_connection_t *connection);


// HTTP 请求上下文结构体
typedef struct http_request_context_t {
	struct lws_client_connect_info info;
    struct lws *wsi;
    char *post_data;
    size_t post_data_len;
    int sent;
	demo_recog_conf_t *conf;
} http_request_context_t;

static const mpf_audio_stream_vtable_t audio_stream_vtable = {
	demo_recog_stream_destroy,
	NULL,
	NULL,
	NULL,
	demo_recog_stream_open,
	demo_recog_stream_close,
	demo_recog_stream_write,
	NULL
};

struct demo_recog_conf_t {
	const char *server;
	apr_int16_t port;
	const char *path;
	apr_uint32_t sample_rate;
	apr_int32_t max_audio_len;
	apr_int32_t speech_complete_timeout;
	apr_int32_t no_input_timeout;
	apt_bool_t ignore_client_header;
	const char* cuid;
	apr_int32_t dev_pid;

	const char* appid;
	const char* appkey;
	const char* origin_name;
	const char* region;
	const char* expiration;
	const char* sign_header;
	const char* conoical_headers;

	apr_int32_t connect_timeout;
	apt_bool_t enable_ssl;
	apr_int32_t retry;
	apr_int32_t retry_interval;

	const char *callback_host; // 回调服务器主机名
	int callback_port;        // 回调服务器端口
	const char *callback_path; // 回调路径
	apt_bool_t callback_enable_ssl;  // 回调是否启用SSL
	apr_int32_t callback_timeout;    // 回调请求超时时间(毫秒)
};

/** Declaration of demo recognizer engine */
struct demo_recog_engine_t {
	apt_consumer_task_t    *task;
	demo_recog_conf_t      *conf;
	lws_context_creation_info ws_info;
	lws_context_creation_info http_info;
	lws_context            *ws_context;
	apt_bool_t             ws_exit;
	lws_context            *http_context;
	apt_bool_t 	           http_exit;
	char*                  xml_template;
};

struct ws_connection_t {
	apr_queue_t *audio_frame_queue;
	apr_queue_t *result_xml_queue;
	struct lws_client_connect_info info;
	struct lws *ws;

	apr_uint32_t ready_to_close;
	apr_uint32_t ws_connected;
	apr_uint32_t ws_stopped;
	apr_int32_t ws_retry;
	apr_int32_t retry_interval;
	lws_sorted_usec_list_t reconnect_sul;
	apt_bool_t req_init;
	char ws_req_id[APR_UUID_FORMATTED_LENGTH+1];
	demo_recog_engine_t *demo_engine;
	demo_recog_channel_t *channel;
	apr_pool_t *pool;
};

apr_queue_t *g_ws_connecting_queue;
apr_queue_t *g_http_connecting_queue;
apr_queue_t *g_ws_closing_queue;
apr_queue_t *g_ws_writing_queue;

/** Declaration of demo recognizer channel */
struct demo_recog_channel_t {
	/** Back pointer to engine */
	demo_recog_engine_t     *demo_engine;
	/** Engine channel base */
	mrcp_engine_channel_t   *channel;

	/** Active (in-progress) recognition request */
	mrcp_message_t          *recog_request;
	/** Pending  response */
	mrcp_message_t          *stop_response;
	/** Indicates whether input timers are started */
	apt_bool_t               timers_started;
	/** Voice activity detector */
    mpf_activity_detector_t *detector;

	ws_connection_t *ws_conn;

	apt_str_t option;

	apr_time_t recv_first_packet;
	apr_time_t recv_first_result;

};

void get_uuid(char u[37]) {
	apr_uuid_t uuid;
	apr_uuid_get(&uuid);
	apr_uuid_format(u, &uuid);
}

static apt_bool_t is_valid_callback(demo_recog_conf_t *conf) {
	if (conf->callback_host == NULL) {
		return FALSE;
	}
	if (conf->callback_port == 0) {
		return FALSE;
	}
	return TRUE;
}

char* replace_placeholder(const char* template, const char* placeholder, const char* value) {
    char* result;
    const char* ins;
    char* tmp;
    int len_placeholder, len_value, len_front, count;

    if (!template || !placeholder || !value) {
        return NULL;
    }
    len_placeholder = strlen(placeholder);
    len_value = strlen(value);

    ins = template;
    for (count = 0; (tmp = strstr(ins, placeholder)); ++count) {
        ins = tmp + len_placeholder;
    }

    tmp = result = malloc(strlen(template) + (len_value - len_placeholder) * count + 1);
    if (!result) {
        return NULL;
    }

    while (count--) {
        ins = strstr(template, placeholder);
        len_front = ins - template;
        tmp = strncpy(tmp, template, len_front) + len_front;
        tmp = strcpy(tmp, value) + len_value;
        template += len_front + len_placeholder;
    }
    strcpy(tmp, template);
    return result;
}

typedef enum {
	DEMO_RECOG_MSG_OPEN_CHANNEL,
	DEMO_RECOG_MSG_CLOSE_CHANNEL,
	DEMO_RECOG_MSG_REQUEST_PROCESS
} demo_recog_msg_type_e;


/** Declaration of demo recognizer task message */
struct demo_recog_msg_t {
	demo_recog_msg_type_e  type;
	mrcp_engine_channel_t *channel; 
	mrcp_message_t        *request;
};

static apt_bool_t demo_recog_conf_load(mrcp_engine_t *engine);

static apt_bool_t demo_recog_msg_signal(demo_recog_msg_type_e type, mrcp_engine_channel_t *channel, mrcp_message_t *request);
static apt_bool_t demo_recog_msg_process(apt_task_t *task, apt_task_msg_t *msg);

/** Declare this macro to set plugin version */
MRCP_PLUGIN_VERSION_DECLARE

/**
 * Declare this macro to use log routine of the server, plugin is loaded from.
 * Enable/add the corresponding entry in logger.xml to set a cutsom log source priority.
 *    <source name="RECOG-PLUGIN" priority="DEBUG" masking="NONE"/>
 */
MRCP_PLUGIN_LOG_SOURCE_IMPLEMENT(RECOG_PLUGIN,"RECOG-PLUGIN")

/** Use custom log source mark */
#define RECOG_LOG_MARK   APT_LOG_MARK_DECLARE(RECOG_PLUGIN)

static char *hex_to_str(const unsigned char *data, size_t len) {
    char *hex_str = (char *)malloc(len * 2 + 1);
	memset(hex_str, 0, len * 2 + 1);
    for (size_t i = 0; i < len; i++) {
        sprintf(hex_str + i * 2, "%02x", data[i]);
    }
    return hex_str;
}


void get_path_with_sn(ws_connection_t *connection) {
	size_t path_size = strlen(connection->demo_engine->conf->path) + 1;
	connection->info.path =apr_palloc(connection->pool, path_size + 37);
	memset((void*)connection->info.path, 0, path_size + 37);
	memcpy((void*)connection->info.path, connection->demo_engine->conf->path,
		strlen(connection->demo_engine->conf->path));
	static const char* sn = "?sn=";
	memcpy((void*)connection->info.path + path_size - 1, sn, 4);
	memcpy((void*)connection->info.path + path_size + 3, connection->ws_req_id, 36);
}

static void ws_connect(ws_connection_t *connection) {

	if (apr_atomic_read32(&connection->ready_to_close) == 0 && apr_atomic_read32(&connection->ws_connected) == 0) {
		connection->ws = lws_client_connect_via_info(&connection->info);
		if (!connection->ws) {
			apt_log(RECOG_LOG_MARK, APT_PRIO_ERROR, "Websocket connect %s failed", connection->ws_req_id);
			return;
		}
		apt_log(RECOG_LOG_MARK, APT_PRIO_DEBUG, "Websocket connect %s", connection->ws_req_id);
	}

}

static void ws_sul_reconnect(lws_sorted_usec_list_t *sul) {

	ws_connection_t *connection = lws_container_of(sul, ws_connection_t, reconnect_sul);
	ws_connect(connection);

}

static int ws_callback(struct lws *wsi, enum lws_callback_reasons reason,
		void *user, void *in, size_t len) {
	
	apt_log(RECOG_LOG_MARK, APT_PRIO_DEBUG, "ws_callback reason %d", reason);

	switch (reason) {
		case LWS_CALLBACK_OPENSSL_PERFORM_SERVER_CERT_VERIFICATION:
		case LWS_CALLBACK_OPENSSL_LOAD_EXTRA_CLIENT_VERIFY_CERTS:
		case LWS_CALLBACK_OPENSSL_LOAD_EXTRA_SERVER_VERIFY_CERTS:
		case LWS_CALLBACK_OPENSSL_CONTEXT_REQUIRES_PRIVATE_KEY:
		case LWS_CALLBACK_SSL_INFO:
		case LWS_CALLBACK_PROTOCOL_INIT:
		case LWS_CALLBACK_PROTOCOL_DESTROY:
		case LWS_CALLBACK_WSI_CREATE:
		case LWS_CALLBACK_WSI_DESTROY:
			// 这些回调不需要connection结构体，直接返回
			return 0;
		default:
			break;
	}

	ws_connection_t *connection = NULL;

	int rv = apr_queue_trypop(g_ws_connecting_queue, (void**)&connection);
	if (rv == APR_SUCCESS) {
		ws_connect(connection);
	}

	rv = apr_queue_trypop(g_ws_closing_queue, (void**)&connection);
	if (rv == APR_SUCCESS) {
		apt_log(RECOG_LOG_MARK, APT_PRIO_DEBUG, "Websocket close %s", connection->ws_req_id);
		apr_atomic_set32(&connection->ready_to_close, 1);
		lws_callback_on_writable(connection->ws);
	}

	rv = apr_queue_trypop(g_ws_writing_queue, (void**)&connection);
	if (rv == APR_SUCCESS) {
		if (apr_atomic_read32(&connection->ready_to_close) == 0 && apr_atomic_read32(&connection->ws_stopped) == 0) {
			lws_callback_on_writable(connection->ws);
		}
	}

	// 安全地获取connection指针
	connection = user;
	if (connection == NULL || wsi == NULL) {
		return 0;
	}

	// 验证connection结构体的有效性
	if (connection->pool == NULL || connection->demo_engine == NULL) {
		apt_log(RECOG_LOG_MARK, APT_PRIO_WARNING, "Invalid connection structure in callback");
		return 0;
	}

	if (apr_atomic_read32(&connection->ready_to_close) && apr_atomic_read32(&connection->ws_stopped) == 0) {
		apt_log(RECOG_LOG_MARK, APT_PRIO_DEBUG, "Websocket stop reason %d in %s", reason, in);
		apr_atomic_set32(&connection->ws_stopped, 1);
		return -1;
	}

	if (apr_atomic_read32(&connection->ws_stopped)) {
		if (connection && connection->pool) {
			apr_pool_destroy(connection->pool);
			connection->pool = NULL;
			apt_log(RECOG_LOG_MARK, APT_PRIO_INFO, "Connection pool destroyed %s", connection->ws_req_id);
			free(connection);
			connection = NULL;
		}
		return 0;
	}

	if (reason == LWS_CALLBACK_CLIENT_APPEND_HANDSHAKE_HEADER) {
		// add customer headers

	} else if (reason == LWS_CALLBACK_CLIENT_ESTABLISHED) {
		apr_atomic_set32(&connection->ws_connected, 1);

		apt_log(RECOG_LOG_MARK, APT_PRIO_INFO, "Connect ws %s %s server ok", connection->info.path, connection->ws_req_id);

		connection->req_init = FALSE;
		lws_callback_on_writable(wsi);

	} else if (reason == LWS_CALLBACK_CLIENT_RECEIVE) {
		apr_atomic_set32(&connection->ws_connected, 1);
		apt_log(RECOG_LOG_MARK, APT_PRIO_DEBUG, "recv size %d\n", len);
		if (wsi && !lws_frame_is_binary(wsi)) {

			apt_log(RECOG_LOG_MARK, APT_PRIO_INFO, "recv result %s\n", in);
			cJSON *json = cJSON_Parse(in);
			if (!json) {
				apt_log(RECOG_LOG_MARK, APT_PRIO_ERROR, "Websocket parse json error %s", in);
				return -1;
			}

			int start_time_int = 0;
			int end_time_int = 0;
			char *text = NULL;

			cJSON *type = cJSON_GetObjectItemCaseSensitive(json, "type");
			if (cJSON_IsString(type) && strcasecmp(type->valuestring, "FIN_TEXT") == 0) {
				cJSON *err_no = cJSON_GetObjectItemCaseSensitive(json, "err_no");
				if (cJSON_IsNumber(err_no) && err_no->valueint != 0) {
					apt_log(RECOG_LOG_MARK, APT_PRIO_ERROR, "Websocket recv result error %s", in);
					return -1;
				}

				cJSON *start_time = cJSON_GetObjectItemCaseSensitive(json, "start_time");
				cJSON *end_time = cJSON_GetObjectItemCaseSensitive(json, "end_time");
				cJSON *result = cJSON_GetObjectItemCaseSensitive(json, "result");
				if (cJSON_IsString(result)) {
					if (cJSON_IsNumber(start_time) && cJSON_IsNumber(end_time)) {
						start_time_int = start_time->valueint;
						end_time_int = end_time->valueint;
					}
					int size = strlen(result->valuestring);
					if (size > 0) {
						text = strdup(result->valuestring);
					}
				}
			} 
			if (text != NULL) {
				// 原有的结果处理
				if (push_result_to_queue(text, start_time_int, end_time_int, connection) != TRUE) {
					apt_log(RECOG_LOG_MARK, APT_PRIO_ERROR, "Push result to queue failed");
				}

				if (is_valid_callback(connection->demo_engine->conf)) {
					send_result_to_callback(text, start_time_int, end_time_int, connection);
				}

				free(text);
			}
			cJSON_Delete(json);

		}


	} else if (reason == LWS_CALLBACK_CLIENT_WRITEABLE) {
		apr_atomic_set32(&connection->ws_connected, 1);

		if (connection->req_init == FALSE) {
			// 参考文档地址: https://cloud.baidu.com/doc/SPEECH/s/jlbxejt2i
			/*
			{
  		      "type": "START",
  		      "data": {
  		          "appid": 105xxx17,
  		          "appkey": "UA4oPSxxxxkGOuFbb6",
  		          "dev_pid": 15372,  # 识别模型，比如普通话还是英语，是否要加标点等
  		          "lm_id": xxxx,  # 自训练平台才有这个参数
  		          "cuid": "cuid-1",  # 随便填不影响使用。机器的mac或者其它唯一id，页面上计算UV用。
  		          # 下面是固定参数
  		          "format": "pcm"，
  		          "sample": 16000
  		      }
			}
			*/

			cJSON *req = cJSON_CreateObject();
			cJSON_AddStringToObject(req, "type", "START");
			cJSON *data = cJSON_CreateObject();
			cJSON_AddNumberToObject(data, "appid", atol(connection->demo_engine->conf->appid));
			cJSON_AddStringToObject(data, "appkey",connection->demo_engine->conf->appkey);
			cJSON_AddNumberToObject(data, "dev_pid", connection->demo_engine->conf->dev_pid);
			cJSON_AddStringToObject(data, "format", "pcm");
			cJSON_AddNumberToObject(data, "sample", connection->demo_engine->conf->sample_rate);
			cJSON_AddStringToObject(data, "cuid", connection->demo_engine->conf->cuid);
			cJSON_AddItemToObject(req, "data", data);

			char *raw = cJSON_PrintUnformatted(req);
			int size = strlen(raw);

			apt_log(RECOG_LOG_MARK, APT_PRIO_INFO, "write raw %s", raw);

			unsigned char * tmp = malloc(LWS_PRE + size);
			memcpy(tmp + LWS_PRE, raw, size);
			int ret = lws_write(wsi, tmp + LWS_PRE, size, LWS_WRITE_TEXT);
			free(tmp);
			free(raw);
			cJSON_Delete(req);
			
			if (ret < 0) {
				apt_log(RECOG_LOG_MARK, APT_PRIO_ERROR, "lws write failed %d, will close %s", ret, connection->ws_req_id);
				return -1;
			}

			connection->req_init = TRUE;
		}	

		int writable_size = MAX_LWS_WRITE_SIZE;
		unsigned char* assembled_frames = malloc(writable_size);
		memset(assembled_frames, 0, writable_size);
		int pos = 0;

		while (TRUE) {
			mpf_codec_frame_t *frame = NULL;

			apt_log(RECOG_LOG_MARK, APT_PRIO_DEBUG, "audio frame queue size %d", apr_queue_size(connection->audio_frame_queue));
			apr_status_t rv = apr_queue_trypop(connection->audio_frame_queue, (void**)&frame);
			if (rv == APR_SUCCESS) {
				if (pos + frame->size > writable_size) {
					writable_size = writable_size << 1;
					assembled_frames = realloc(assembled_frames, writable_size);
				}
				memcpy(assembled_frames + pos, frame->buffer, frame->size);
				pos += frame->size;
				
				free(frame->buffer);
				free(frame);

				if (pos > MAX_LWS_WRITE_SIZE) {
					break;
				}
			} else {
				break;
			}
			
		}

		if (pos == 0) {
			free(assembled_frames);
			return 0;
		}

		apt_log(RECOG_LOG_MARK, APT_PRIO_DEBUG, "ready to send audio data size %d to asr server %s", pos, connection->ws_req_id);

		int ret = 0;
		unsigned char* tmp = malloc(LWS_PRE + pos);
		memcpy(tmp + LWS_PRE, assembled_frames, pos);
		ret = lws_write(wsi, tmp + LWS_PRE, pos, LWS_WRITE_BINARY);
		free(assembled_frames);
		free(tmp);

		if (ret < 0) {
			apt_log(RECOG_LOG_MARK, APT_PRIO_ERROR, "lws write failed %d, will close %s", ret, connection->ws_req_id);
			return -1;
		}


	} else if (reason == LWS_CALLBACK_CLIENT_CLOSED || reason == LWS_CALLBACK_WS_PEER_INITIATED_CLOSE) {
		
		apr_atomic_set32(&connection->ws_connected, 0);

		connection->req_init = FALSE;
		apt_log(RECOG_LOG_MARK, APT_PRIO_INFO, "Websocket closed LWS_CALLBACK_CLIENT_CLOSED req_id=%s err=%s", connection->ws_req_id, in);

		if (connection->ws_retry < 0 || connection->ws_retry-- > 0) {
			apt_log(RECOG_LOG_MARK, APT_PRIO_INFO, "Websocket reconnect req_id=%s after %dus", connection->ws_req_id, connection->retry_interval * 1000);
			lws_sul_schedule(connection->demo_engine->ws_context, 0, &connection->reconnect_sul, ws_sul_reconnect, connection->retry_interval*1000);
		}

	} else if (reason == LWS_CALLBACK_CLIENT_CONNECTION_ERROR) {
		apt_log(RECOG_LOG_MARK, APT_PRIO_ERROR, "WEbsocket LWS_CALLBACK_CLIENT_ERROR req_id=%s err=%s", connection->ws_req_id, in);
		
		apr_atomic_set32(&connection->ws_connected, 0);
		connection->req_init = FALSE;
		if (connection->ws_retry < 0 || connection->ws_retry-- > 0) {
			apt_log(RECOG_LOG_MARK, APT_PRIO_INFO, "Websocket reconnect req_id=%s after %dus", connection->ws_req_id, connection->retry_interval * 1000);
			lws_sul_schedule(connection->demo_engine->ws_context, 0, &connection->reconnect_sul, ws_sul_reconnect, connection->retry_interval*1000);
		}
	}

	return 0;
}

#define WS_CLIENT_NAME "ws-client"
#define HTTP_CLINET_NAME "http-client"

static const struct lws_protocols ws_protocols[] = {
    { 
        "ws-client",
        ws_callback,
        0,
        0,
        0,
        0,
        0
    },
   
    { NULL, NULL, 0, 0 }
};

static const struct lws_protocols http_protocols[] = {
	 {
        "http-client",
        http_callback,
        0,
		0,
		0,
		0,
		0
    },
    { NULL, NULL, 0, 0 }
};

/** Create demo recognizer engine */
MRCP_PLUGIN_DECLARE(mrcp_engine_t*) mrcp_plugin_create(apr_pool_t *pool)
{
	demo_recog_engine_t *demo_engine = apr_palloc(pool,sizeof(demo_recog_engine_t));
	apt_task_t *task;
	apt_task_vtable_t *vtable;
	apt_task_msg_pool_t *msg_pool;

	int rv = apr_queue_create(&g_ws_connecting_queue, MAX_QUEUE_SIZE, pool);
	if (rv != APR_SUCCESS) {
		apt_log(RECOG_LOG_MARK, APT_PRIO_ERROR, "Create ws connecting queue failed");
		return FALSE;
	}

	rv = apr_queue_create(&g_http_connecting_queue, MAX_QUEUE_SIZE, pool);
	if (rv != APR_SUCCESS) {
		apt_log(RECOG_LOG_MARK, APT_PRIO_ERROR, "Create http connection queue failed");
		return FALSE;
	}

	rv = apr_queue_create(&g_ws_closing_queue, MAX_QUEUE_SIZE, pool);
	if (rv != APR_SUCCESS) {
		apt_log(RECOG_LOG_MARK, APT_PRIO_ERROR, "Create ws connecting queue failed");
		return FALSE;
	}

	rv = apr_queue_create(&g_ws_writing_queue, MAX_QUEUE_SIZE, pool);
	if (rv != APR_SUCCESS) {
		apt_log(RECOG_LOG_MARK, APT_PRIO_ERROR, "Create ws writing queue failed");
		return FALSE;
	}

	msg_pool = apt_task_msg_pool_create_dynamic(sizeof(demo_recog_msg_t),pool);
	demo_engine->task = apt_consumer_task_create(demo_engine,msg_pool,pool);
	if(!demo_engine->task) {
		return NULL;
	}
	task = apt_consumer_task_base_get(demo_engine->task);
	apt_task_name_set(task,RECOG_ENGINE_TASK_NAME);
	vtable = apt_task_vtable_get(task);
	if(vtable) {
		vtable->process_msg = demo_recog_msg_process;
	}

	/* create engine base */
	return mrcp_engine_create(
				MRCP_RECOGNIZER_RESOURCE,  /* MRCP resource identifier */
				demo_engine,               /* object to associate */
				&engine_vtable,            /* virtual methods table of engine */
				pool);                     /* pool to allocate memory from */
}

static apt_bool_t demo_recog_conf_load(mrcp_engine_t *engine) {
  	char *file_path = apt_confdir_filepath_get(engine->dir_layout, "asr.xml", engine->pool);
	if (!file_path) {
		return FALSE;
	}

	demo_recog_engine_t *demo_engine = engine->obj;

	demo_engine->conf = apr_palloc(engine->pool, sizeof(demo_recog_conf_t));

	demo_engine->xml_template = apr_palloc(engine->pool, 1024);
	memset((void*)demo_engine->xml_template, 0, 1024);

	demo_engine->conf->server = NULL;
	demo_engine->conf->port = 0;
	demo_engine->conf->path = NULL;
	demo_engine->conf->connect_timeout = 30000;
	demo_engine->conf->callback_timeout = 30000;
	demo_engine->conf->enable_ssl = FALSE;
	demo_engine->conf->sample_rate = 16000;
	demo_engine->conf->retry = -1;
	demo_engine->conf->retry_interval = 3000;
	demo_engine->conf->max_audio_len = 500;
	demo_engine->conf->no_input_timeout = 30000;
	demo_engine->conf->speech_complete_timeout = 60000;
	demo_engine->conf->ignore_client_header = FALSE;
	demo_engine->conf->callback_enable_ssl = FALSE;
	demo_engine->conf->callback_host = NULL;
	demo_engine->conf->callback_port = 0;
	demo_engine->conf->callback_path = NULL;
	// parse asr.xml
	apr_xml_parser *parser = NULL;
	apr_xml_doc *xml_doc = NULL;
	apr_file_t *fd = NULL;
	apr_status_t rv;

	apt_log(RECOG_LOG_MARK, APT_PRIO_INFO, "Open Config File [%s]", file_path);
	rv = apr_file_open(&fd, file_path, APR_READ|APR_BINARY, 0, engine->pool);
	if (rv != APR_SUCCESS) {
		apt_log(RECOG_LOG_MARK, APT_PRIO_ERROR, "Failed to Open Config File [%s]", file_path);
		return FALSE;
	}

    rv = apr_xml_parse_file(engine->pool, &parser, &xml_doc, fd, 16000);
	if (rv != APR_SUCCESS) {
        apt_log(RECOG_LOG_MARK, APT_PRIO_ERROR, "Failed to Parse Config File [%s]", file_path);
        xml_doc = NULL;
		apr_file_close(fd);
		return FALSE;
	}

	const apr_xml_elem *root = xml_doc->root;

	if (!root || strcasecmp(root->name, "asr") != 0) {
		apr_file_close(fd);
		return FALSE;
	}

	const char* version = NULL;
	apr_xml_attr *attr = NULL;

	for (attr = root->attr; attr; attr = attr->next) {
		if (strcasecmp(attr->name, "version") == 0) {
			version = attr->value;
			break;
		}
	}
	if (!version) {
		apt_log(RECOG_LOG_MARK, APT_PRIO_ERROR, "Unknown Version");
		apr_file_close(fd);
		return FALSE;
	}

	const apr_xml_elem *elem;
	for (elem = root->first_child; elem; elem = elem->next) {
        if (strcasecmp(elem->name, "algorithm") == 0) {

			const apr_xml_elem *child_elem;
			for (child_elem = elem->first_child; child_elem; child_elem = child_elem->next) {
				if (strcasecmp(child_elem->name, "host") == 0 && child_elem->first_cdata.first != NULL) {
					demo_engine->conf->server= apr_pstrdup(engine->pool, child_elem->first_cdata.first->text);
				} else if (strcasecmp(child_elem->name, "port") == 0 && child_elem->first_cdata.first != NULL) {
					demo_engine->conf->port = atol(child_elem->first_cdata.first->text);
				} else if (strcasecmp(child_elem->name, "path") == 0 && child_elem->first_cdata.first != NULL) {
					demo_engine->conf->path = apr_pstrdup(engine->pool, child_elem->first_cdata.first->text);
				} else if (strcasecmp(child_elem->name, "sample-rate") == 0 && child_elem->first_cdata.first != NULL) {
					demo_engine->conf->sample_rate = atol(child_elem->first_cdata.first->text);
				} else if (strcasecmp(child_elem->name, "max-audio-len") == 0 && child_elem->first_cdata.first != NULL) {
					demo_engine->conf->max_audio_len = atol(child_elem->first_cdata.first->text);
				} else if (strcasecmp(child_elem->name, "no-input-timeout") == 0 && child_elem->first_cdata.first != NULL) {
					demo_engine->conf->no_input_timeout = atol(child_elem->first_cdata.first->text);
				} else if (strcasecmp(child_elem->name, "speech-complete-timeout") == 0 && child_elem->first_cdata.first != NULL) {
					demo_engine->conf->speech_complete_timeout = atol(child_elem->first_cdata.first->text);
				} else if (strcasecmp(child_elem->name, "dev-pid") == 0 && child_elem->first_cdata.first != NULL) {
					demo_engine->conf->dev_pid = atol(child_elem->first_cdata.first->text);
				} else if (strcasecmp(child_elem->name, "cuid") == 0 && child_elem->first_cdata.first != NULL) {
					demo_engine->conf->cuid = apr_pstrdup(engine->pool, child_elem->first_cdata.first->text);
				} else if (strcasecmp(child_elem->name, "ignore-client-header") == 0 && child_elem->first_cdata.first != NULL) {
					demo_engine->conf->ignore_client_header = atol(child_elem->first_cdata.first->text);
				} else if (strcasecmp(child_elem->name, "connect-timeout") == 0 && child_elem->first_cdata.first != NULL) {
                    demo_engine->conf->connect_timeout = atol(child_elem->first_cdata.first->text);
                } else if (strcasecmp(child_elem->name, "enable-ssl") == 0 && child_elem->first_cdata.first != NULL) {
					if (strcasecmp(child_elem->first_cdata.first->text, "1") == 0) {
						demo_engine->conf->enable_ssl = TRUE;
					}
				} else if (strcasecmp(child_elem->name, "retry") == 0 && child_elem->first_cdata.first != NULL) {
					demo_engine->conf->retry = atol(child_elem->first_cdata.first->text);
				} else if (strcasecmp(child_elem->name, "retry-interval") == 0 && child_elem->first_cdata.first != NULL) {
					demo_engine->conf->retry_interval = atol(child_elem->first_cdata.first->text);
				}
			}

        } else if (strcasecmp(elem->name, "auth") == 0) {

        	const apr_xml_elem *child_elem;
            for (child_elem = elem->first_child; child_elem; child_elem = child_elem->next) {

				if (strcasecmp(child_elem->name, "appid") == 0 && child_elem->first_cdata.first != NULL) {
					demo_engine->conf->appid = apr_pstrdup(engine->pool, child_elem->first_cdata.first->text);
				} else if (strcasecmp(child_elem->name, "appkey") == 0 && child_elem->first_cdata.first != NULL) {
					demo_engine->conf->appkey = apr_pstrdup(engine->pool, child_elem->first_cdata.first->text);
				}
            }

		} else if (strcasecmp(elem->name, "callback") == 0) {
			const apr_xml_elem *child_elem;
			for (child_elem = elem->first_child; child_elem; child_elem = child_elem->next) {
				if (strcasecmp(child_elem->name, "host") == 0 && child_elem->first_cdata.first != NULL) {
					demo_engine->conf->callback_host = apr_pstrdup(engine->pool, child_elem->first_cdata.first->text);
				} else if (strcasecmp(child_elem->name, "port") == 0 && child_elem->first_cdata.first != NULL) {
					demo_engine->conf->callback_port = atoi(child_elem->first_cdata.first->text);
				} else if (strcasecmp(child_elem->name, "path") == 0 && child_elem->first_cdata.first != NULL) {
					demo_engine->conf->callback_path = apr_pstrdup(engine->pool, child_elem->first_cdata.first->text);
				} else if (strcasecmp(child_elem->name, "enable-ssl") == 0 && child_elem->first_cdata.first != NULL) {
					if (strcasecmp(child_elem->first_cdata.first->text, "1") == 0) {
						demo_engine->conf->callback_enable_ssl = TRUE;
					}
				} else if (strcasecmp(child_elem->name, "timeout") == 0 && child_elem->first_cdata.first != NULL) {
					demo_engine->conf->callback_timeout = atol(child_elem->first_cdata.first->text);
				}
				
			}
		}
    }

	if (demo_engine->conf->server == NULL || demo_engine->conf->port == 0 || demo_engine->conf->path == NULL) {
		apt_log(RECOG_LOG_MARK, APT_PRIO_ERROR, "Invalid Url");
		apr_file_close(fd);
		return FALSE;
	}

	apr_file_close(fd);

	file_path = apt_confdir_filepath_get(engine->dir_layout, "asr_result_template.xml", engine->pool);
	if (!file_path) {
		return FALSE;
	}

	apt_log(RECOG_LOG_MARK, APT_PRIO_INFO, "Open ASR Tempalte File [%s]", file_path);

	apr_size_t size;

	FILE* fp = fopen(file_path, "rb");
	if (!fp) {
		apt_log(RECOG_LOG_MARK, APT_PRIO_ERROR, "Failed to Open Template File [%s]", file_path);
		return FALSE;
	}

	size = fread(demo_engine->xml_template, 1, 1024, fp);

	if (size > 1024) {
		apt_log(RECOG_LOG_MARK, APT_PRIO_ERROR, "Template File is too long [%s]", file_path);
		fclose(fp);
		return FALSE;
	}
	fclose(fp);

    return TRUE;
}

/** Destroy recognizer engine */
static apt_bool_t demo_recog_engine_destroy(mrcp_engine_t *engine)
{
	demo_recog_engine_t *demo_engine = engine->obj;
	if(demo_engine->task) {
		apt_task_t *task = apt_consumer_task_base_get(demo_engine->task);
		apt_task_destroy(task);
		demo_engine->task = NULL;
	}

	return TRUE;
}

void* APR_THREAD_FUNC ws_service_worker(apr_thread_t *thread, void *data) {

	demo_recog_engine_t *demo_engine = data;
	if (demo_engine == NULL) {
		return NULL;
	}

	apr_thread_name_set("WS Loop");
	apt_log(RECOG_LOG_MARK, APT_PRIO_INFO, "Websocket service will start");
	while (!demo_engine->ws_exit) {
		lws_service(demo_engine->ws_context, 0);
	}

	apt_log(RECOG_LOG_MARK, APT_PRIO_INFO, "Websocket service will exit");
	lws_context_destroy(demo_engine->ws_context);

	apr_thread_exit(thread, APR_SUCCESS);

	return NULL;
}

void* APR_THREAD_FUNC http_service_work(apr_thread_t *thread, void *data) {
	demo_recog_engine_t *demo_engine = data;
	if (demo_engine == NULL) {
		return NULL;
	}

	apr_thread_name_set("Http Loop");
	apt_log(RECOG_LOG_MARK, APT_PRIO_INFO, "http service will start");
	while (!demo_engine->http_exit) {
		lws_service(demo_engine->http_context, 0);
	}

	apt_log(RECOG_LOG_MARK, APT_PRIO_INFO, "http service will exit");
	lws_context_destroy(demo_engine->http_context);

	apr_thread_exit(thread, APR_SUCCESS);

	return NULL;
}

/** Open recognizer engine */
static apt_bool_t demo_recog_engine_open(mrcp_engine_t *engine)
{
	demo_recog_engine_t *demo_engine = engine->obj;
	if(demo_engine->task) {
		apt_task_t *task = apt_consumer_task_base_get(demo_engine->task);
		apt_task_start(task);
	}

    apt_bool_t res = demo_recog_conf_load(engine);
    if (res == FALSE) {
		apt_log(RECOG_LOG_MARK, APT_PRIO_ERROR, "Recog parse conf failed");
		return FALSE;
	}

	// websocket loop thread
	demo_engine->ws_exit = FALSE;

	memset(&demo_engine->ws_info, 0, sizeof(demo_engine->ws_info));

	demo_engine->ws_info.port = CONTEXT_PORT_NO_LISTEN;
	if (demo_engine->conf->enable_ssl) {
		demo_engine->ws_info.options = LWS_SERVER_OPTION_DO_SSL_GLOBAL_INIT;
	} else {
		demo_engine->ws_info.options = 0;
	}
	demo_engine->ws_info.count_threads = 8;
	demo_engine->ws_info.protocols = ws_protocols;
	demo_engine->ws_info.user = NULL;
	demo_engine->ws_info.connect_timeout_secs = demo_engine->conf->connect_timeout / 1000;

	demo_engine->ws_context = lws_create_context(&demo_engine->ws_info);
	if (demo_engine->ws_context == NULL) {
		apt_log(RECOG_LOG_MARK, APT_PRIO_ERROR, "Create websocket context failed");
		return FALSE;
	}

	apr_thread_t *thread;
	apr_status_t status = apr_thread_create(&thread, NULL, ws_service_worker, demo_engine, engine->pool);
	if (status != APR_SUCCESS) {
		apt_log(RECOG_LOG_MARK, APT_PRIO_ERROR, "Create APR thread failed");
		return FALSE;
	}

	// http loop thread
	demo_engine->http_exit = FALSE;
	memset(&demo_engine->http_info, 0, sizeof(demo_engine->http_info));
	demo_engine->http_info.port = CONTEXT_PORT_NO_LISTEN;
	if (demo_engine->conf->callback_enable_ssl) {
		demo_engine->http_info.options = LWS_SERVER_OPTION_DO_SSL_GLOBAL_INIT;
	} else {
		demo_engine->http_info.options = 0;
	}
	demo_engine->http_info.count_threads = 8;
	demo_engine->http_info.protocols = http_protocols;
	demo_engine->http_info.user = NULL;
	demo_engine->http_info.connect_timeout_secs = demo_engine->conf->callback_timeout / 1000;

	demo_engine->http_context = lws_create_context(&demo_engine->http_info);
	if (demo_engine->http_context == NULL) {
		apt_log(RECOG_LOG_MARK, APT_PRIO_ERROR, "Create http context failed");
		return FALSE;
	}

	apr_thread_t *thread_http;
	 status = apr_thread_create(&thread_http, NULL, http_service_work, demo_engine, engine->pool);
	if (status != APR_SUCCESS) {
		apt_log(RECOG_LOG_MARK, APT_PRIO_ERROR, "Create APR thread failed");
		return FALSE;
	}

	return mrcp_engine_open_respond(engine,TRUE);
}

/** Close recognizer engine */
static apt_bool_t demo_recog_engine_close(mrcp_engine_t *engine)
{
	demo_recog_engine_t *demo_engine = engine->obj;
	if(demo_engine->task) {
		apt_task_t *task = apt_consumer_task_base_get(demo_engine->task);
		apt_task_terminate(task,TRUE);
	}
	return mrcp_engine_close_respond(engine);
}

static mrcp_engine_channel_t* demo_recog_engine_channel_create(mrcp_engine_t *engine, apr_pool_t *pool)
{
	mpf_stream_capabilities_t *capabilities;
	mpf_termination_t *termination; 

	/* create demo recog channel */
	demo_recog_channel_t *recog_channel = apr_palloc(pool, sizeof(demo_recog_channel_t));
	recog_channel->demo_engine = engine->obj;
	recog_channel->recog_request = NULL;
	recog_channel->stop_response = NULL;
    recog_channel->detector = mpf_activity_detector_create(pool);
	recog_channel->option.length = 0;
	recog_channel->recv_first_packet = -1;
	recog_channel->recv_first_result = -1;

    capabilities = mpf_sink_stream_capabilities_create(pool);

	if (recog_channel->demo_engine->conf->sample_rate == 8000) {
		mpf_codec_capabilities_add(
			&capabilities->codecs,
			MPF_SAMPLE_RATE_8000,
			"LPCM");
	} else if (recog_channel->demo_engine->conf->sample_rate == 16000) {
		mpf_codec_capabilities_add(
			&capabilities->codecs,
			MPF_SAMPLE_RATE_16000,
			"LPCM");
	} else {
		apt_log(RECOG_LOG_MARK, APT_PRIO_ERROR, "Invalid sample rate %d", recog_channel->demo_engine->conf->sample_rate);
		return NULL;
	}

	/* create media termination */
	termination = mrcp_engine_audio_termination_create(
			recog_channel,        /* object to associate */
			&audio_stream_vtable, /* virtual methods table of audio stream */
			capabilities,         /* stream capabilities */
			pool);                /* pool to allocate memory from */

	/* create engine channel base */
	recog_channel->channel = mrcp_engine_channel_create(
			engine,               /* engine */
			&channel_vtable,      /* virtual methods table of engine channel */
			recog_channel,        /* object to associate */
			termination,          /* associated media termination */
			pool); /* pool to allocate memory from */

	return recog_channel->channel;
}

/** Destroy engine channel */
static apt_bool_t demo_recog_channel_destroy(mrcp_engine_channel_t *channel)
{
	/* nothing to destrtoy */
	return TRUE;
}

/** Open engine channel (asynchronous response MUST be sent)*/
static apt_bool_t demo_recog_channel_open(mrcp_engine_channel_t *channel)
{
	return demo_recog_msg_signal(DEMO_RECOG_MSG_OPEN_CHANNEL,channel,NULL);
}

/** Close engine channel (asynchronous response MUST be sent)*/
static apt_bool_t demo_recog_channel_close(mrcp_engine_channel_t *channel)
{
	return demo_recog_msg_signal(DEMO_RECOG_MSG_CLOSE_CHANNEL,channel,NULL);
}

/** Process MRCP channel request (asynchronous response MUST be sent)*/
static apt_bool_t demo_recog_channel_request_process(mrcp_engine_channel_t *channel, mrcp_message_t *request)
{
	return demo_recog_msg_signal(DEMO_RECOG_MSG_REQUEST_PROCESS,channel,request);
}

/** Process RECOGNIZE request */
static apt_bool_t demo_recog_channel_recognize(mrcp_engine_channel_t *channel, mrcp_message_t *request, mrcp_message_t *response)
{
	/* process RECOGNIZE request */
	mrcp_recog_header_t *recog_header;
	demo_recog_channel_t *recog_channel = channel->method_obj;
	const mpf_codec_descriptor_t *descriptor = mrcp_engine_sink_stream_codec_get(channel);

	if(!descriptor) {
		apt_log(RECOG_LOG_MARK,APT_PRIO_WARNING,"Failed to Get Codec Descriptor " APT_SIDRES_FMT, MRCP_MESSAGE_SIDRES(request));
		response->start_line.status_code = MRCP_STATUS_CODE_METHOD_FAILED;
		return FALSE;
	}

	recog_channel->timers_started = TRUE;

	/* get recognizer header */
	recog_header = mrcp_resource_header_get(request);
	if(recog_header && !recog_channel->demo_engine->conf->ignore_client_header) {
		if(mrcp_resource_header_property_check(request,RECOGNIZER_HEADER_START_INPUT_TIMERS) == TRUE) {
			recog_channel->timers_started = recog_header->start_input_timers;
		}
		if(mrcp_resource_header_property_check(request,RECOGNIZER_HEADER_NO_INPUT_TIMEOUT) == TRUE) {
			mpf_activity_detector_noinput_timeout_set(recog_channel->detector,recog_header->no_input_timeout);
		}
		if(mrcp_resource_header_property_check(request,RECOGNIZER_HEADER_SPEECH_COMPLETE_TIMEOUT) == TRUE) {
			mpf_activity_detector_silence_timeout_set(recog_channel->detector,recog_header->speech_complete_timeout);
		}
	} else {
		mpf_activity_detector_noinput_timeout_set(recog_channel->detector,
			recog_channel->demo_engine->conf->no_input_timeout);
		mpf_activity_detector_silence_timeout_set(recog_channel->detector,
			recog_channel->demo_engine->conf->speech_complete_timeout);
	}

	response->start_line.request_state = MRCP_REQUEST_STATE_INPROGRESS;
	/* send asynchronous response */
	mrcp_engine_channel_message_send(channel,response);
	recog_channel->recog_request = request;

	if (!recog_channel->timers_started) {
		// demo_recog_start_of_timers(recog_channel);
		recog_channel->timers_started = TRUE;
	}

	apr_status_t rv = apr_queue_trypush(g_ws_connecting_queue, recog_channel->ws_conn);
	if (rv == APR_EOF) {
		return FALSE;
	}

	lws_cancel_service(recog_channel->demo_engine->ws_context);
	
	return TRUE;
}

/** Process STOP request */
static apt_bool_t demo_recog_channel_stop(mrcp_engine_channel_t *channel, mrcp_message_t *request, mrcp_message_t *response)
{
	/* process STOP request */
	demo_recog_channel_t *recog_channel = channel->method_obj;
	/* store STOP request, make sure there is no more activity and only then send the response */
	recog_channel->stop_response = response;
	return TRUE;
}

/** Process START-INPUT-TIMERS request */
static apt_bool_t demo_recog_channel_timers_start(mrcp_engine_channel_t *channel, mrcp_message_t *request, mrcp_message_t *response)
{
	demo_recog_channel_t *recog_channel = channel->method_obj;
	recog_channel->timers_started = TRUE;
	return mrcp_engine_channel_message_send(channel,response);
}

/** Dispatch MRCP request */
static apt_bool_t demo_recog_channel_request_dispatch(mrcp_engine_channel_t *channel, mrcp_message_t *request)
{
	apt_bool_t processed = FALSE;
	apr_xml_parser* parser = NULL;
	apr_status_t rv;
	demo_recog_channel_t *recog_channel = channel->method_obj;
	mrcp_message_t *response = mrcp_response_create(request,request->pool);
	switch(request->start_line.method_id) {
		case RECOGNIZER_SET_PARAMS:
			break;
		case RECOGNIZER_GET_PARAMS:
			break;
		case RECOGNIZER_DEFINE_GRAMMAR:
			// TODO: 增加 grammar.xml 解析 用来传递动态参数
			break;
		case RECOGNIZER_RECOGNIZE:
			processed = demo_recog_channel_recognize(channel,request,response);
			break;
		case RECOGNIZER_GET_RESULT:
			break;
		case RECOGNIZER_START_INPUT_TIMERS:
			processed = demo_recog_channel_timers_start(channel,request,response);
			break;
		case RECOGNIZER_STOP:
			processed = demo_recog_channel_stop(channel,request,response);
			break;
		default:
			break;
	}
	if(processed == FALSE) {
		/* send asynchronous response for not handled request */
		mrcp_engine_channel_message_send(channel,response);
	}
	return TRUE;
}

/** Callback is called from MPF engine context to destroy any additional data associated with audio stream */
static apt_bool_t demo_recog_stream_destroy(mpf_audio_stream_t *stream)
{
	return TRUE;
}

/** Callback is called from MPF engine context to perform any action before open */
static apt_bool_t demo_recog_stream_open(mpf_audio_stream_t *stream, mpf_codec_t *codec)
{
	return TRUE;
}

/** Callback is called from MPF engine context to perform any action after close */
static apt_bool_t demo_recog_stream_close(mpf_audio_stream_t *stream)
{
	return TRUE;
}

/* Raise demo START-OF-INPUT event */
static apt_bool_t demo_recog_start_of_input(demo_recog_channel_t *recog_channel)
{
	/* create START-OF-INPUT event */
	mrcp_message_t *message = mrcp_event_create(
						recog_channel->recog_request,
						RECOGNIZER_START_OF_INPUT,
						recog_channel->recog_request->pool);
	if(!message) {
		return FALSE;
	}

	/* set request state */
	message->start_line.request_state = MRCP_REQUEST_STATE_INPROGRESS;
	/* send asynch event */
	return mrcp_engine_channel_message_send(recog_channel->channel,message);
}

static apt_bool_t demo_recog_start_of_timers(demo_recog_channel_t *recog_channel)
{
	mrcp_message_t *message = mrcp_request_create(recog_channel->recog_request->resource, 
		recog_channel->channel->mrcp_version,
		RECOGNIZER_START_INPUT_TIMERS,
		recog_channel->recog_request->pool);
	if(!message) {
		return FALSE;
	}

	message->channel_id = recog_channel->recog_request->channel_id;

	apt_log(RECOG_LOG_MARK, APT_PRIO_INFO, "start send START_INPUT_TIMERS %s", recog_channel->recog_request->channel_id.session_id.buf);

	return mrcp_engine_channel_message_send(recog_channel->channel,message);
}

/* INTERMEDIATE-RESULT  */
static apt_bool_t demo_recog_intermediate_result(demo_recog_channel_t *recog_channel) {

	if (apr_queue_size(recog_channel->ws_conn->result_xml_queue) == 0) {
		return TRUE;
	}

	mrcp_message_t *message = mrcp_event_create(
								recog_channel->recog_request,
								RECOGNIZER_INTERMEDIATE_RESULT,
								recog_channel->recog_request->pool);
	apt_str_t *xml = NULL;
	apt_log(RECOG_LOG_MARK, APT_PRIO_DEBUG, "result queue size %d", apr_queue_size(recog_channel->ws_conn->result_xml_queue));
	apr_status_t rv = apr_queue_trypop(recog_channel->ws_conn->result_xml_queue, (void **)&xml) ;
	if (rv != APR_SUCCESS) {
		xml = NULL ;
	}
	message->start_line.request_state = MRCP_REQUEST_STATE_INPROGRESS;
	if (xml) {
		apt_string_assign_n(&message->body, xml->buf, xml->length, message->pool);
		free(xml->buf);
		free(xml);
		mrcp_generic_header_t *generic_header;
		generic_header = mrcp_generic_header_prepare(message);
		if(generic_header) {
			/* set content types */
			apt_string_assign(&generic_header->content_type,"application/x-nlsml",message->pool);
			mrcp_generic_header_property_add(message,GENERIC_HEADER_CONTENT_TYPE);
		}
	}
	/* send asynch event */
	return mrcp_engine_channel_message_send(recog_channel->channel,message);

}


/* Raise demo RECOGNITION-COMPLETE event */
static apt_bool_t demo_recog_recognition_complete(demo_recog_channel_t *recog_channel, mrcp_recog_completion_cause_e cause)
{

	mrcp_recog_header_t *recog_header;
	/* create RECOGNITION-COMPLETE event */
	mrcp_message_t *message = mrcp_event_create(
						recog_channel->recog_request,
						RECOGNIZER_RECOGNITION_COMPLETE,
						recog_channel->recog_request->pool);
	if(!message) {
		return FALSE;
	}


	/* get/allocate recognizer header */
	recog_header = mrcp_resource_header_prepare(message);
	if(recog_header) {
		/* set completion cause */
		recog_header->completion_cause = cause;
		mrcp_resource_header_property_add(message,RECOGNIZER_HEADER_COMPLETION_CAUSE);
	}
	/* set request state */
	message->start_line.request_state = MRCP_REQUEST_STATE_COMPLETE;

	// if(cause == RECOGNIZER_COMPLETION_CAUSE_SUCCESS) {

	// }

	recog_channel->recog_request = NULL;
	/* send asynch event */
	return mrcp_engine_channel_message_send(recog_channel->channel,message);
}


static apt_bool_t push_result_to_queue(const char* result, int start_time, int end_time, ws_connection_t *connection) {


	char* template = strdup(connection->demo_engine->xml_template);

	char* tmp = NULL;

	apr_time_t now = apr_time_now();
	apr_time_exp_t exploded_time;
	char time_buf[20];

	tmp = replace_placeholder(template, "{{result}}", result);
	free(template);
	template = tmp;

	apr_time_exp_lt(&exploded_time, now - (end_time - start_time) * 1000);
	memset(&time_buf, 0, 20);
	snprintf(time_buf, 20, "%04d-%02d-%02d %02d:%02d:%02d", 
			exploded_time.tm_year + 1900, 
        	exploded_time.tm_mon + 1,
        	exploded_time.tm_mday,
        	exploded_time.tm_hour,
        	exploded_time.tm_min,
        	exploded_time.tm_sec);

	tmp = replace_placeholder(template, "{{start_time}}", time_buf);
	free(template);
	template = tmp;

	apr_time_exp_lt(&exploded_time, now);
	memset(&time_buf, 0, 20);
	snprintf(time_buf, 20, "%04d-%02d-%02d %02d:%02d:%02d", 
			exploded_time.tm_year + 1900,
        	exploded_time.tm_mon + 1,
        	exploded_time.tm_mday,
        	exploded_time.tm_hour,
        	exploded_time.tm_min,
        	exploded_time.tm_sec);
	tmp = replace_placeholder(template, "{{end_time}}", time_buf);
	free(template);
	template = tmp;

	tmp = replace_placeholder(template, "{{req_id}}", connection->ws_req_id);
	free(template);
	template = tmp;

	apt_str_t *xml = malloc(sizeof(apt_str_t));
	int size = strlen(template);
	// use malloc, because apr_palloc can not release deep memory at time when queue pop
	xml->buf = malloc(size);
	memset(xml->buf, 0, size);
	xml->length = size;
	memcpy(xml->buf, template, size);
	free(template);

	apr_status_t rv = apr_queue_trypush(connection->result_xml_queue, xml);
	if (rv != APR_SUCCESS) {
		free(xml->buf);
		free(xml);
		return FALSE;
	}
	apt_log(RECOG_LOG_MARK, APT_PRIO_DEBUG, "xml queue size %d current xml size %d", apr_queue_size(connection->result_xml_queue), size);

	return TRUE;
}


static apt_bool_t push_frame_to_queue(const mpf_frame_t *frame, ws_connection_t *connection) {

	if ((frame->type & MEDIA_FRAME_TYPE_AUDIO) != MEDIA_FRAME_TYPE_AUDIO || frame->codec_frame.buffer == NULL || frame->codec_frame.size == 0) {
		return TRUE;
	}

	if (apr_atomic_read32(&connection->ws_connected) == 0) {
		return TRUE;
	}

	if (apr_queue_size(connection->audio_frame_queue) > connection->demo_engine->conf->max_audio_len / CODEC_FRAME_TIME_BASE) {
		if (connection->ws) {
			apr_queue_trypush(g_ws_writing_queue, connection);
			lws_cancel_service(connection->demo_engine->ws_context);
		}
	}

	mpf_codec_frame_t *dst = malloc(sizeof(mpf_codec_frame_t));
	dst->buffer = malloc(frame->codec_frame.size);
	dst->size = frame->codec_frame.size;
	memcpy(dst->buffer, frame->codec_frame.buffer, dst->size);

	apt_log(RECOG_LOG_MARK, APT_PRIO_DEBUG, "push frame %d to queue (%d)", frame->codec_frame.size, apr_queue_size(connection->audio_frame_queue));

	apr_status_t rv = apr_queue_trypush(connection->audio_frame_queue, dst);
	if (rv != APR_SUCCESS) {
		free(dst->buffer);
		free(dst);
		return FALSE;
	}

    return TRUE;
}

/** Callback is called from MPF engine context to write/send new frame */
static apt_bool_t demo_recog_stream_write(mpf_audio_stream_t *stream, const mpf_frame_t *frame)
{
	demo_recog_channel_t *recog_channel = stream->obj;
	if(recog_channel->stop_response) {
		/* send asynchronous response to STOP request */
		mrcp_engine_channel_message_send(recog_channel->channel,recog_channel->stop_response);
		recog_channel->stop_response = NULL;
		recog_channel->recog_request = NULL;
		return TRUE;
	}

	if (recog_channel->recv_first_packet == -1) {
		recog_channel->recv_first_packet = apr_time_now();
		char id[128];
		memset(id, 0, 128);
		strncpy(id, recog_channel->channel->id.buf, recog_channel->channel->id.length);
		apt_log(RECOG_LOG_MARK, APT_PRIO_INFO, "Get a channel, channel_id=%s", id);
	}

	if(recog_channel->recog_request) {
		mpf_detector_event_e det_event = mpf_activity_detector_process(recog_channel->detector,frame);
		switch(det_event) {
			case MPF_DETECTOR_EVENT_ACTIVITY:
				apt_log(RECOG_LOG_MARK,APT_PRIO_INFO,"Detected Voice Activity " APT_SIDRES_FMT,
					MRCP_MESSAGE_SIDRES(recog_channel->recog_request));
				demo_recog_start_of_input(recog_channel);

				break;
			case MPF_DETECTOR_EVENT_INACTIVITY:
				apt_log(RECOG_LOG_MARK,APT_PRIO_INFO,"Detected Voice Inactivity " APT_SIDRES_FMT,
					MRCP_MESSAGE_SIDRES(recog_channel->recog_request));
				break;
			case MPF_DETECTOR_EVENT_NOINPUT:
				apt_log(RECOG_LOG_MARK,APT_PRIO_INFO,"Detected Noinput " APT_SIDRES_FMT,
					MRCP_MESSAGE_SIDRES(recog_channel->recog_request));
				if(recog_channel->timers_started == TRUE) {
					demo_recog_recognition_complete(recog_channel,RECOGNIZER_COMPLETION_CAUSE_NO_INPUT_TIMEOUT);
				}
				break;
			default:
				break;
		}

		if(recog_channel->recog_request) {
			if((frame->type & MEDIA_FRAME_TYPE_EVENT) == MEDIA_FRAME_TYPE_EVENT) {
				if(frame->marker == MPF_MARKER_START_OF_EVENT) {
					apt_log(RECOG_LOG_MARK,APT_PRIO_INFO,"Detected Start of Event " APT_SIDRES_FMT " id:%d",
						MRCP_MESSAGE_SIDRES(recog_channel->recog_request),
						frame->event_frame.event_id);
				}
				else if(frame->marker == MPF_MARKER_END_OF_EVENT) {
					apt_log(RECOG_LOG_MARK,APT_PRIO_INFO,"Detected End of Event " APT_SIDRES_FMT " id:%d duration:%d ts",
						MRCP_MESSAGE_SIDRES(recog_channel->recog_request),
						frame->event_frame.event_id,
						frame->event_frame.duration);
				}
			}
		}

		if (push_frame_to_queue(frame, recog_channel->ws_conn) == FALSE) {
			return FALSE;
		}
		demo_recog_intermediate_result(recog_channel);

	}
	return TRUE;
}

static apt_bool_t demo_recog_msg_signal(demo_recog_msg_type_e type, mrcp_engine_channel_t *channel, mrcp_message_t *request)
{
	apt_bool_t status = FALSE;
	demo_recog_channel_t *demo_channel = channel->method_obj;
	demo_recog_engine_t *demo_engine = demo_channel->demo_engine;
	apt_task_t *task = apt_consumer_task_base_get(demo_engine->task);
	apt_task_msg_t *msg = apt_task_msg_get(task);
	if(msg) {
		demo_recog_msg_t *demo_msg;
		msg->type = TASK_MSG_USER;
		demo_msg = (demo_recog_msg_t*) msg->data;

		demo_msg->type = type;
		demo_msg->channel = channel;
		demo_msg->request = request;
		status = apt_task_msg_signal(task,msg);
	}
	return status;
}

static apt_bool_t demo_recog_msg_process(apt_task_t *task, apt_task_msg_t *msg)
{
	demo_recog_msg_t *demo_msg = (demo_recog_msg_t*)msg->data;
	demo_recog_channel_t *demo_channel = demo_msg->channel->method_obj;
	apr_status_t rv;
	ws_connection_t *connection;
	switch(demo_msg->type) {
		case DEMO_RECOG_MSG_OPEN_CHANNEL:

			connection = malloc( sizeof(ws_connection_t));

			apr_pool_create(&connection->pool, NULL);

			rv = apr_queue_create(&connection->audio_frame_queue, MAX_QUEUE_SIZE, connection->pool);
			if (rv != APR_SUCCESS) {
				apt_log(RECOG_LOG_MARK, APT_PRIO_ERROR, "Create queue failed");
				return FALSE;
			}

			rv = apr_queue_create(&connection->result_xml_queue, MAX_QUEUE_SIZE, connection->pool);
			if (rv != APR_SUCCESS) {
				apt_log(RECOG_LOG_MARK, APT_PRIO_ERROR, "Create queue failed");
				return FALSE;
			}

			memset(connection->ws_req_id, 0, APR_UUID_FORMATTED_LENGTH + 1);
			memset(&connection->info, 0, sizeof(connection->info));

			connection->demo_engine = demo_channel->demo_engine;

			connection->info.context = demo_channel->demo_engine->ws_context;
			connection->info.address = demo_channel->demo_engine->conf->server;
			connection->info.host = demo_channel->demo_engine->conf->server;
			connection->info.origin = demo_channel->demo_engine->conf->server;
			connection->info.port = demo_channel->demo_engine->conf->port;

			get_uuid(connection->ws_req_id);
			get_path_with_sn(connection);


			if (demo_channel->demo_engine->conf->enable_ssl) {
				connection->info.ssl_connection =LCCSCF_USE_SSL;
			}
			connection->info.local_protocol_name = WS_CLIENT_NAME;
			connection->info.userdata = connection;
			connection->ws_retry = demo_channel->demo_engine->conf->retry;
			connection->retry_interval = demo_channel->demo_engine->conf->retry_interval;

			apr_atomic_init(connection->pool);
			apr_atomic_set32(&connection->ready_to_close, 0);
			apr_atomic_set32(&connection->ws_connected, 0);
			apr_atomic_set32(&connection->ws_stopped, 0);

			connection->channel = demo_channel;
			demo_channel->ws_conn = connection;
			/* open channel and send asynch response */
			mrcp_engine_channel_open_respond(demo_msg->channel,TRUE);
			break;
		case DEMO_RECOG_MSG_CLOSE_CHANNEL:
		{
			connection = demo_channel->ws_conn;
			// free queue deep memory
			while (TRUE) {
				mpf_codec_frame_t *frame;

				apr_status_t rv = apr_queue_trypop(connection->audio_frame_queue, (void**)&frame);
				if (rv == APR_EAGAIN || rv == APR_EOF) {
					break;
				}
				free(frame->buffer);
				free(frame);
			}
			while (TRUE) {
				apt_str_t *xml;

				apr_status_t rv = apr_queue_trypop(connection->result_xml_queue, (void**)&xml);
				if (rv == APR_EAGAIN || rv == APR_EOF) {
					break;
				}
				free(xml->buf);
				free(xml);
			}
			apr_atomic_set32(&connection->ready_to_close, 1);

			if (apr_atomic_read32(&connection->ws_connected)) {
				apt_log(RECOG_LOG_MARK, APT_PRIO_INFO, "Websocket ready to close the connection %s", connection->ws_req_id);
				apr_status_t rv = apr_queue_trypush(g_ws_closing_queue, connection);
				if (rv == APR_EOF) {
					return FALSE;
				}
				lws_cancel_service(connection->demo_engine->ws_context);
			} else {
				if (connection->pool) {
					apr_pool_destroy(connection->pool);
					connection->pool = NULL;
				}
				apt_log(RECOG_LOG_MARK, APT_PRIO_INFO, "Channel %s closed, free pool", connection->channel->channel->id.buf);
				free(connection);
				connection = NULL;
			}

			mrcp_engine_channel_close_respond(demo_msg->channel);
			break;
		}
		case DEMO_RECOG_MSG_REQUEST_PROCESS:
			demo_recog_channel_request_dispatch(demo_msg->channel,demo_msg->request);
			break;
		default:
			break;
	}
	return TRUE;
}



// HTTP 协议的回调函数
static int http_callback(struct lws *wsi, enum lws_callback_reasons reason,
                        void *user, void *in, size_t len)
{


	apt_log(RECOG_LOG_MARK, APT_PRIO_DEBUG, "Http callback reason %d\n", reason);
	http_request_context_t *ctx = NULL;
	int rv = apr_queue_trypop(g_http_connecting_queue, (void**)&ctx);
	if (rv == APR_SUCCESS) {
		ctx->wsi = lws_client_connect_via_info(&ctx->info);
    	if (!ctx->wsi) {
     	   apt_log(RECOG_LOG_MARK, APT_PRIO_ERROR, "Failed to connect to callback server");
        	return FALSE;
    	}
	}

	ctx = user;
	if (ctx == NULL || wsi == NULL) {
		return 0;
	}

	int status, n;
	char buffer[LWS_PRE + 4096] = { 0 };
    switch (reason) {
        case LWS_CALLBACK_CLIENT_CONNECTION_ERROR:
            apt_log(RECOG_LOG_MARK, APT_PRIO_ERROR, "HTTP request failed: %s", in ? (char *)in : "(null)");
            if (ctx && ctx->post_data) {
                free(ctx->post_data);
            }
			if (ctx) {
				free(ctx);
				ctx = NULL;
			}
            break;


		case LWS_CALLBACK_RECEIVE_CLIENT_HTTP_READ:

			if (len > sizeof(buffer)) {
				snprintf(buffer, sizeof(buffer), "%s", (char*)in);
			} else {
				snprintf(buffer, len, "%s", (char*)in);
			}
			apt_log(RECOG_LOG_MARK, APT_PRIO_INFO, "recv callback result %s", buffer);
			break;

		case LWS_CALLBACK_RECEIVE_CLIENT_HTTP:
			status = lws_http_client_http_response(ctx->wsi);

			n = sizeof(buffer) - LWS_PRE;
			if (lws_http_client_read(wsi, (char**)&buffer, &n) < 0)
				return -1;
			apt_log(RECOG_LOG_MARK, APT_PRIO_INFO, "Recv http body %d", status);
			break;

		case LWS_CALLBACK_CLIENT_APPEND_HANDSHAKE_HEADER:
			if (!lws_http_is_redirected_to_get(wsi)) {
				apt_log(RECOG_LOG_MARK, APT_PRIO_INFO, "will post body");
				unsigned char **p = (unsigned char **)in;
        		unsigned char *end = (*p) + len;
				if (lws_add_http_header_by_token(ctx->wsi,
					WSI_TOKEN_HTTP_CONTENT_TYPE,
					(unsigned char *)"application/json",
					16, p, end)) {
					return -1;
				}
				char content_length[32];
        		int content_length_len = sprintf(content_length, "%zu", ctx->post_data_len);
				if (lws_add_http_header_by_token(wsi,
            		WSI_TOKEN_HTTP_CONTENT_LENGTH,
            		(unsigned char *)content_length,
            		content_length_len, p, end)) {
            		return -1;
        		}
				lws_client_http_body_pending(ctx->wsi, 1);
				lws_callback_on_writable(ctx->wsi);
			}
				
				
			break;

		case LWS_CALLBACK_CLIENT_HTTP_WRITEABLE:
			
			if (ctx->sent) {
				break;
			}

			apt_log(RECOG_LOG_MARK, APT_PRIO_DEBUG, "HTTP write json body %s", ctx->post_data);
			int n = lws_write_http(wsi, ctx->post_data, ctx->post_data_len);
			free(ctx->post_data);
			ctx->post_data = NULL;
			if (n != ctx->post_data_len) {
				if (n > 0) {
					lws_client_http_body_pending(wsi, 1);
                    lws_callback_on_writable(wsi);
				} else {
					if (n < 0) {
                		return -1;
            		}
				}
			} else {
				lws_client_http_body_pending(wsi, 0);
            	ctx->sent = 1;
			}
            
            break;

        case LWS_CALLBACK_CLOSED_CLIENT_HTTP:
            apt_log(RECOG_LOG_MARK, APT_PRIO_DEBUG, "HTTP connection closed");
            if (ctx && ctx->post_data) {
                free(ctx->post_data);
            }
			if (ctx) {
				free(ctx);
				ctx = NULL;
			}
            break;

        default:
            break;
    }

    return 0;
}

// 发送结果到回调服务器
static apt_bool_t send_result_to_callback(const char* text, int start_time, int end_time, ws_connection_t *connection) {
    if (!is_valid_callback(connection->demo_engine->conf)) {
		apt_log(RECOG_LOG_MARK, APT_PRIO_ERROR, "Callback server configuration is missing");
        return FALSE;
    }

    cJSON *json = cJSON_CreateObject();
	/*
	{
		"phoneticText": "",
		"beginTime": 123,
		"endTime": 150
	}
	*/

    cJSON_AddStringToObject(json, "phoneticText", text);
	cJSON_AddNumberToObject(json, "beginTime", start_time);
	cJSON_AddNumberToObject(json, "endTime", end_time);

    char *post_data = cJSON_PrintUnformatted(json);
    cJSON_Delete(json);

    // 创建 HTTP 客户端连接信息
    struct lws_client_connect_info i;
    memset(&i, 0, sizeof(i));
    i.context = connection->demo_engine->http_context;
    i.port = connection->demo_engine->conf->callback_port;
    i.address = connection->demo_engine->conf->callback_host;
    i.path = connection->demo_engine->conf->callback_path;
    i.host = i.address;
    i.origin = i.address;
	i.method = "POST";
	i.local_protocol_name = HTTP_CLINET_NAME;
    i.ssl_connection = connection->demo_engine->conf->callback_enable_ssl ? LCCSCF_USE_SSL : 0;

    // 创建请求上下文
    http_request_context_t *ctx = (http_request_context_t *)malloc(sizeof(http_request_context_t));
    if (!ctx) {
        apt_log(RECOG_LOG_MARK, APT_PRIO_ERROR, "Failed to allocate HTTP request context");
        free(post_data);
        return FALSE;
    }
    
    memset(ctx, 0, sizeof(http_request_context_t));
    ctx->post_data = post_data;
    ctx->post_data_len = strlen(post_data);
    ctx->sent = 0;
	ctx->conf = connection->demo_engine->conf;
    i.userdata = ctx;
	ctx->info = i;

	apr_status_t rv = apr_queue_trypush(g_http_connecting_queue, ctx);
	if (rv == APR_EOF) {
		apt_log(RECOG_LOG_MARK, APT_PRIO_ERROR, "Push http connecting failed");
		return FALSE;
	}
	lws_cancel_service(connection->demo_engine->http_context);

    return TRUE;
}
