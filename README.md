### 项目说明
本项目实现了 mrcp asr 功能，可以通过 mrcp 客户端发送语音，服务收到后会讲语音转换成文本，并通过 mrcp 进行传输，同时也通过回调服务可以接收对应文本。
asr 服务使用的百度智能云实时识别。(https://cloud.baidu.com/doc/SPEECH/s/jlbxejt2i)


### unimrcp版本
基于 unimrcp1.6.0版本


### 编译

先安装依赖
```
cd unimrcp-deps-1.3.0
./build-dep-libs.sh -s 或 ./build-dep-libs.sh -s --arm (arm架构)
```

```
apt install libexpat1-dev -y
```

```
tar zxvf openssl-1.0.2d.tar.gz
cd openssl-1.0.2d
./config shared -fPIC 
make
make install_sw
```

```
mkdir .build
cd .build
cmake .. -DCMAKE_EXPORT_COMPILE_COMMANDS=ON -DLWS_WITHOUT_CLIENT=OFF -DLWS_WITHOUT_TESTAPPS=ON  -DLWS_WITHOUT_TEST_SERVER_EXTPOLL=ON -DLWS_WITHOUT_TEST_CLIENT=ON -DBUILD_TESTING=OFF -DAPR_LIBRARY=/usr/local/apr/lib/libapr-1.so -DAPR_INCLUDE_DIR=/usr/local/apr/include/apr-1 -DAPU_LIBRARY=/usr/local/apr/lib/libaprutil-1.so -DAPU_INCLUDE_DIR=/usr/local/apr/include/apr-1 -DASR_OPENSSL_INCLUDE_DIRS=/usr/local/ssl/include -DASR_OPENSSL_LIBRARIES="/usr/local/ssl/lib/libssl.so;/usr/local/ssl/lib/libcrypto.so" -DLWS_OPENSSL_INCLUDE_DIRS=/usr/local/ssl/include -DLWS_OPENSSL_LIBRARIES="/usr/local/ssl/lib/libssl.so;/usr/local/ssl/lib/libcrypto.so"
make install
```


### 配置说明

```
<?xml version="1.0" encoding="UTF-8"?>
<asr version="1.0">

    <algorithm>
        <host>vop.baidu.com</host>
        <port>443</port>
        <connect-timeout>5000</connect-timeout>
        <enable-ssl>1</enable-ssl>
        <retry>-1</retry>
        <retry-interval>5000</retry-interval>
        <path>/realtime_asr</path>
        <!-- 百度智能云只支持 16000 -->
        <sample-rate>16000</sample-rate>
        <!-- 每次收到多少 ms 的音频，就发送给百度智能云 -->
        <max-audio-len>160</max-audio-len>
        <no-input-timeout>5000</no-input-timeout>
        <speech-complete-timeout>3000</speech-complete-timeout>
        <dev-pid>15372</dev-pid>
        <!-- 与百度智能云实时语音识别的 cuid 参数一致 -->
        <cuid>my-mac-id</cuid>
        <ignore-client-header>0</ignore-client-header>
        <allow-intermediate>0</allow-intermediate>
    </algorithm>

    <auth>
        <!-- 百度智能云 appid 和 appkey -->
        <appid>xxxxxx</appid>
        <appkey>xxxxxxxxxxxxx</appkey>
    </auth>

    <callback>
        <!-- 回调服务地址 -->
        <host>127.0.0.1</host>
        <port>9090</port>
        <path>/callback</path>
        <enable-ssl>0</enable-ssl>
        <timeout>5000</timeout>
    </callback>

</asr>
```

### 验证

1. 启动 mrcp server
```
cd $(install_dir)
./bin/unimrcpserver -r .
```


2. 启动 http server 结果回调服务
```
python3 http.server.py
```

3. 运行mrcp 客户端程序
```
cd $(install_dir)
./bin/asrclient -r .

> run grammar.xml asr-16k.pcm
```

