# cloud_function/main.py
from flask import Flask, request, jsonify
import time
import json

app = Flask(__name__)

# ฟังก์ชัน Sorting ที่จะรันบน Cloud
@app.route('/', methods=['POST']) # กำหนดให้รับเฉพาะ POST request
def cloud_sort_data():
    """
    Web Service ที่รับชุดข้อมูลมาเพื่อจัดเรียง
    """
    
    # 1. อ่านข้อมูลจาก HTTP Request
    try:
        data = request.get_data(as_text=True)
        request_json = json.loads(data)
        
        if 'data' in request_json:
            data_to_sort = request_json['data']
        else:
            return jsonify({"error": "No 'data' provided in request body."}), 400
    except Exception as e:
        return jsonify({"error": f"Error parsing input: {str(e)}"}), 400

    # 2. วัดเวลาและรัน Sorting
    start_time = time.time()
    
    sorted_data = sorted(data_to_sort)
    
    end_time = time.time()
    execution_time = end_time - start_time
    
    # 3. เตรียมผลลัพธ์
    response_data = {
        "status": "success",
        "data_size": len(data_to_sort),
        "execution_time_seconds": execution_time
        # ไม่ส่งข้อมูลที่จัดเรียงกลับไป
    }
    
    return jsonify(response_data)

if __name__ == '__main__':
    # สำหรับรันบนเครื่อง Local
    app.run(debug=True)