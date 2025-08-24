#!/usr/bin/env python3
# -*- coding: utf-8 -*-

from flask import Flask, request, jsonify
import json
import sys
import os
import logging

os.environ['PYTHONIOENCODING'] = 'utf-8'

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler(sys.stdout)
    ]
)
logger = logging.getLogger(__name__)

if hasattr(sys.stdout, 'reconfigure'):
    sys.stdout.reconfigure(encoding='utf-8')

def safe_encode_text(text):
    if text is None:
        return ""
    
    if isinstance(text, bytes):
        try:
            text = text.decode('utf-8')
        except UnicodeDecodeError:
            text = text.decode('utf-8', errors='replace')
    
    if not isinstance(text, str):
        text = str(text)
    
    if '\\u' in text:
        try:
            text = json.loads(f'"{text}"')
        except (json.JSONDecodeError, ValueError):
            try:
                text = text.encode('latin1').decode('unicode_escape')
            except (UnicodeDecodeError, UnicodeEncodeError):
                pass
    
    return text

def safe_log_info(message):
    try:
        safe_message = safe_encode_text(message)
        logger.info(safe_message)
    except Exception as e:
        logger.error(f"Logging error: {e}")

def safe_log_error(message):
    try:
        safe_message = safe_encode_text(message)
        logger.error(safe_message)
    except Exception as e:
        logger.error(f"Error logging error: {e}")

app = Flask(__name__)

@app.route('/callback', methods=['POST'])
def handle_asr_callback():
    try:
        raw_data = request.get_data()
        if isinstance(raw_data, bytes):
            raw_data = raw_data.decode('utf-8')
        data = json.loads(raw_data)
        
        phonetic_text = safe_encode_text(data.get('phoneticText', ''))
        source = safe_encode_text(data.get('source', ''))
        begin_time = safe_encode_text(data.get('beginTime', ''))
        end_time = safe_encode_text(data.get('endTime', ''))
        
        safe_log_info("Received ASR callback request:")
        safe_log_info(f"Phonetic Text: {phonetic_text}")
        safe_log_info(f"Source: {source}")
        safe_log_info(f"Begin Time: {begin_time}")
        safe_log_info(f"End Time: {end_time}")
        
        return jsonify({
            "code": 0,
            "message": "success"
        })
    except Exception as e:
        error_msg = f"Error processing request: {str(e)}"
        safe_log_error(error_msg)
        return jsonify({
            "code": -1,
            "message": "Processing error"
        }), 200

if __name__ == '__main__':
    safe_log_info("Server starting at http://0.0.0.0:9090/callback")
    app.run(host='0.0.0.0', port=9090, debug=True)
