import time
import random
import os
from typing import List
from multiprocessing import Pool
from dask import delayed, compute
from dask.distributed import Client

# --- ฟังก์ชัน Sorting หลัก (Regular Computing) ---

def regular_sort(data: List[int]) -> float:
    """
    Performs standard sequential sorting (used as the performance baseline).
    Returns the execution time in seconds.
    """
    start_time = time.time()
    
    # Run the sorting function (ใช้ Python's built-in sort)
    sorted_data = sorted(data)
    
    end_time = time.time()
    execution_time = end_time - start_time
    
    return execution_time

# --- การเตรียมข้อมูลและการรัน ---

if __name__ == "__main__":
    # A. เตรียมข้อมูลขนาดใหญ่ (ทดลองที่ 10 ล้านตัวก่อน)
    DATA_SIZE = 10_000_000
    print(f"Generating {DATA_SIZE} random integers...")
    
    # สร้างข้อมูลสุ่ม (Random Integers)
    # เราสร้างชุดข้อมูลเพียงชุดเดียว เพื่อใช้ทดสอบกับทุกรูปแบบการคำนวณ
    data_to_sort = [random.randint(0, DATA_SIZE * 2) for _ in range(DATA_SIZE)]
    print("Data generation complete.")

    # B. รัน Regular Computing (ส่วนที่ 1)
    print("\n--- 1. Running Regular Computing (Sequential) ---")
    
    # ส่งชุดข้อมูลไปให้ฟังก์ชัน Regular Sort และวัดเวลา
    time_reg = regular_sort(data_to_sort)
    
    print(f"Regular Sort Execution Time: {time_reg:.4f} seconds")

def parallel_sort_chunk(data_chunk):
    """ฟังก์ชันย่อยสำหรับการจัดเรียงข้อมูลในแต่ละ Process/Core"""
    # ใช้ฟังก์ชัน sorted() เพื่อจัดเรียงข้อมูลส่วนย่อย
    return sorted(data_chunk)

def run_parallel_computing(data: List[int], time_reg: float) -> float:
    print("\n--- 2. Running Parallel Computing (Multi-process) ---")
    
    # 1. กำหนดจำนวน Core ที่จะใช้
    num_cores = os.cpu_count() or 4
    print(f"Using {num_cores} CPU Cores for parallel processing...")
    
    # 2. แบ่งข้อมูล (Splitting Data)
    chunk_size = len(data) // num_cores
    data_chunks = [data[i:i + chunk_size] for i in range(0, len(data), chunk_size)]
    
    # 3. รันแบบขนานและวัดเวลา
    start_time = time.time()
    
    # สร้าง Pool ของ Processes และแมปงาน
    with Pool(processes=num_cores) as pool:
        # pool.map ส่งแต่ละ 'chunk' ไปให้ 'parallel_sort_chunk' รันพร้อมกัน
        sorted_chunks = pool.map(parallel_sort_chunk, data_chunks)
        
    # 4. รวมผลลัพธ์ (Merging Results)
    # การรวมผลลัพธ์ส่วนย่อยที่จัดเรียงแล้ว (Sequential Merge)
    final_sorted_data = []
    for sublist in sorted_chunks:
        final_sorted_data.extend(sublist)
    # เนื่องจาก sorted_chunks ถูกจัดเรียงภายในแล้ว เราต้องทำการจัดเรียง Merge อีกครั้ง
    # สำหรับงาน Sorting ขนาดใหญ่ การรวมผลลัพธ์ (Merging) เป็นขั้นตอนที่สำคัญและใช้เวลา
    final_sorted_data = sorted(final_sorted_data)
    
    end_time = time.time()
    execution_time = end_time - start_time
    
    print(f"Parallel Sort Execution Time (Multi-process): {execution_time:.4f} seconds")
    
    # แสดงผลเปรียบเทียบ
    speedup = time_reg / execution_time
    print(f"-> Speedup vs Regular: {speedup:.2f}x")
    
    return execution_time

# --- Main Execution Block (ปรับปรุง) ---
if __name__ == "__main__":
    # A. เตรียมข้อมูลขนาดใหญ่ (เหมือนเดิม)
    DATA_SIZE = 10_000_000
    print(f"Generating {DATA_SIZE:,} random integers...")
    data_to_sort = [random.randint(0, DATA_SIZE * 2) for _ in range(DATA_SIZE)]
    print("Data generation complete.")
    
    # B. รัน Regular Computing (ส่วนที่ 1)
    print("\n--- 1. Running Regular Computing (Sequential) ---")
    time_reg = regular_sort(data_to_sort)
    print(f"Regular Sort Execution Time: {time_reg:.4f} seconds")

    # C. รัน Parallel Computing (ส่วนที่ 2)
    time_par = run_parallel_computing(data_to_sort, time_reg)
    
def run_distributed_computing(data: List[int], time_reg: float) -> float:
    print("\n--- 3. Running Distributed Computing (using Dask) ---")
    
    # 1. Start Dask Client (จำลองการตั้งค่า Cluster)
    # เราใช้ Client เพื่อควบคุม Scheduler และ Worker Processes ในเครื่องเดียว
    # Dask จะจัดการการกระจายงานให้กับ Worker เหล่านี้
    client = Client(n_workers=os.cpu_count(), threads_per_worker=1, processes=True)
    print(f"Dask Dashboard link: {client.dashboard_link}")
    print(f"Using {client.nthreads()} Dask threads on {client.nthreads()} workers...")
    
    # 2. แบ่งข้อมูล (Splitting Data)
    num_chunks = os.cpu_count() * 2 # ใช้จำนวน chunks เป็น 2 เท่าของ Core เพื่อให้งานกระจายตัว
    chunk_size = len(data) // num_chunks
    data_chunks = [data[i:i + chunk_size] for i in range(0, len(data), chunk_size)]
    
    # 3. รันแบบกระจายและวัดเวลา
    start_time = time.time()
    
    # ใช้ Dask Delayed เพื่อ "หน่วง" ฟังก์ชัน sort ของแต่ละ chunk
    # และให้ Dask Scheduler จัดการการคำนวณแบบขนาน
    delayed_results = []
    for chunk in data_chunks:
        # delayed() จะไม่รันทันที แต่สร้าง Task graph 
        result = delayed(sorted)(chunk)
        delayed_results.append(result)
        
    # 4. Trigger การคำนวณและรวมผลลัพธ์
    # compute() จะรัน Task graph บน Dask Cluster
    sorted_chunks = compute(*delayed_results)
    
    # 5. รวมผลลัพธ์สุดท้าย (Sequential Merge)
    final_sorted_data = sorted([item for sublist in sorted_chunks for item in sublist])

    end_time = time.time()
    execution_time = end_time - start_time
    
    client.close() # ปิด Dask Client
    
    print(f"Distributed Sort Execution Time (Dask): {execution_time:.4f} seconds")
    
    # แสดงผลเปรียบเทียบ
    speedup = time_reg / execution_time
    print(f"-> Speedup vs Regular: {speedup:.2f}x")
    
    return execution_time

# --- Main Execution Block (ปรับปรุง) ---
if __name__ == "__main__":
    # A. เตรียมข้อมูลขนาดใหญ่ (เหมือนเดิม)
    DATA_SIZE = 5_000_000
    print(f"Generating {DATA_SIZE:,} random integers...")
    data_to_sort = [random.randint(0, DATA_SIZE * 2) for _ in range(DATA_SIZE)]
    print("Data generation complete.")
    
    # B. รัน Regular Computing (ส่วนที่ 1)
    print("\n--- 1. Running Regular Computing (Sequential) ---")
    time_reg = regular_sort(data_to_sort)
    print(f"Regular Sort Execution Time: {time_reg:.4f} seconds")

    # C. รัน Parallel Computing (ส่วนที่ 2)
    time_par = run_parallel_computing(data_to_sort, time_reg)
    
    # D. รัน Distributed Computing (ส่วนที่ 3)
    time_dist = run_distributed_computing(data_to_sort, time_reg)
    
    # E. (พื้นที่สำหรับรันส่วน Cloud Computing ต่อไป)
    # ...