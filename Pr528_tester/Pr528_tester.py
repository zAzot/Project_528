import asyncio
import aiohttp
import time
import random
import string
import sys
import subprocess
import os
import shutil
from datetime import datetime
from tqdm import tqdm
import matplotlib.pyplot as plt
from tabulate import tabulate

BASE_URL = "http://localhost:8000"
ADMIN_CODE = "111"
TARGET_SIZES = [100, 200, 500, 1000, 2000, 5000]
CONCURRENT_HTTP_REQUESTS = 10
NUM_HOSPITALS = 3

BROKER_PATH = r"C:\Azot\Testing-chambers\testing chamber 0008 site test\Project_528\Pr528_Broker\main.py"
WORKER1_PATH = r"C:\Azot\Testing-chambers\testing chamber 0008 site test\Project_528\Pr528_Worker\main.py"
WORKER2_PATH = r"C:\Azot\Testing-chambers\testing chamber 0008 site test\Project_528\Pr528_Worker2\main.py"
BROKER_VENV = r"C:\Azot\Testing-chambers\testing chamber 0008 site test\Project_528\Pr528_Broker\env\Scripts\python.exe"
WORKER1_VENV = r"C:\Azot\Testing-chambers\testing chamber 0008 site test\Project_528\Pr528_Worker\env\Scripts\python.exe"
WORKER2_VENV = r"C:\Azot\Testing-chambers\testing chamber 0008 site test\Project_528\Pr528_Worker2\env\Scripts\python.exe"
QUEUE_DB_CONTAINER_NAME = "pr528-queue-db-container"
QUEUE_DB_PORT = 8003

def log_info(message):
    print(f"[INFO]   {message}")

def log_error(message):
    print(f"[ERROR] {message}")

def log_warn(message):
    print(f"[WARN]  {message}")

def log_test(message):
    print(f"[TEST]  {message}")

def generate_alnum_name(prefix, length=8):
    random_part = ''.join(random.choices(string.ascii_letters + string.digits, k=length))
    return f"{prefix}{random_part}"

def setup_worker2():
    worker1_dir = os.path.dirname(WORKER1_PATH)
    worker2_dir = os.path.dirname(WORKER2_PATH)
    if not os.path.exists(worker2_dir):
        log_info(f"Створення копії Worker2 в {worker2_dir}")
        shutil.copytree(worker1_dir, worker2_dir, ignore_dangling_symlinks=True)
        log_info(f"Worker2 створено")
        return True
    return False

def check_queue_db_container():
    log_info(f"Перевірка контейнера {QUEUE_DB_CONTAINER_NAME}")
    try:
        result = subprocess.run(['docker', 'ps', '--filter', f'name={QUEUE_DB_CONTAINER_NAME}', '--format', '{{.Status}}'], capture_output=True, text=True, timeout=5)
        if result.returncode == 0 and result.stdout.strip():
            log_info(f"Контейнер {QUEUE_DB_CONTAINER_NAME} запущено")
            return True
        else:
            log_error(f"Контейнер {QUEUE_DB_CONTAINER_NAME} не знайдено або не запущено")
            return False
    except Exception as e:
        log_error(f"Помилка перевірки контейнера: {e}")
        return False

async def start_service(python_path, service_path, service_name, service_log, env_vars=None):
    log_info(f"Запуск {service_name}")
    if not os.path.exists(python_path):
        log_error(f"Python не знайдено за шляхом: {python_path}")
        return None
    if not os.path.exists(service_path):
        log_error(f"Скрипт не знайдено за шляхом: {service_path}")
        return None
    env = os.environ.copy()
    env["PYTHONIOENCODING"] = "utf-8"
    if env_vars:
        env.update(env_vars)
    try:
        process = await asyncio.create_subprocess_exec(
            python_path, service_path,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=env
        )
        async def read_output(pipe, log_list, prefix):
            while True:
                line = await pipe.readline()
                if not line:
                    break
                try:
                    decoded = line.decode('utf-8', errors='replace').rstrip()
                except:
                    decoded = str(line)
                if decoded:
                    log_list.append(f"{prefix}: {decoded}")
        asyncio.create_task(read_output(process.stdout, service_log, f"{service_name}_OUT"))
        asyncio.create_task(read_output(process.stderr, service_log, f"{service_name}_ERR"))
        await asyncio.sleep(5)
        log_info(f"{service_name} запущено (PID: {process.pid})")
        return process
    except Exception as e:
        log_error(f"Помилка запуску {service_name}: {e}")
        return None

async def check_healthcheck(url, service_name, max_retries=20):
    log_info(f"Перевірка {service_name} за адресою {url}")
    for i in range(max_retries):
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(f"{url}/healthcheck", timeout=3) as resp:
                    if resp.status == 200:
                        log_info(f"{service_name} відповідає зі статусом 200")
                        return True
                    else:
                        log_warn(f"{service_name} статус {resp.status}, спроба {i+1}/{max_retries}")
        except asyncio.CancelledError:
            log_warn(f"Перевірку {service_name} скасовано")
            return False
        except Exception as e:
            log_warn(f"{service_name} не відповідає: {str(e)[:100]}, спроба {i+1}/{max_retries}")
        await asyncio.sleep(2)
    log_error(f"{service_name} не запустився після {max_retries} спроб")
    return False

async def stop_service(process, service_name):
    if process and process.returncode is None:
        log_info(f"Зупинка {service_name} (PID: {process.pid})")
        try:
            process.terminate()
            await asyncio.sleep(3)
            if process.returncode is None:
                log_warn(f"{service_name} не зупинився, примусове завершення")
                process.kill()
                await asyncio.sleep(1)
            log_info(f"{service_name} зупинено")
        except Exception as e:
            log_error(f"Помилка при зупинці {service_name}: {e}")

async def login(session, username, password):
    data = {"username": username, "password": password}
    async with session.post(f"{BASE_URL}/token", data=data) as resp:
        if resp.status == 200:
            json_resp = await resp.json()
            return json_resp.get("access_token")
        else:
            text = await resp.text()
            log_error(f"Логін {username} невдалий: {resp.status} - {text[:200]}")
            return None

async def register_user(session, username, password="TestPassword123!", email=None):
    if email is None:
        email = f"{username}@test.com"
    data = {"username": username, "email": email, "password": password}
    async with session.post(f"{BASE_URL}/register", data=data) as resp:
        if resp.status != 200:
            text = await resp.text()
            log_error(f"Реєстрація {username} невдала: {resp.status} - {text[:200]}")
            return resp.status, text
        return resp.status, None

async def admin_register(session, username, email, password, admin_code):
    data = {"username": username, "email": email, "password": password, "admin_code": admin_code}
    async with session.post(f"{BASE_URL}/admin/register", data=data) as resp:
        if resp.status != 200:
            text = await resp.text()
            log_error(f"Реєстрація адміна невдала: {resp.status} - {text[:200]}")
            return resp.status
        return resp.status

async def clear_all_tables(session):
    async with session.post(f"{BASE_URL}/test/clear-all-tables") as resp:
        if resp.status != 200:
            text = await resp.text()
            log_error(f"Помилка очищення таблиць: {resp.status} - {text[:200]}")
            return False
        return True

async def clear_all_queues(session):
    async with session.post(f"{BASE_URL}/test/clear-all-queues") as resp:
        if resp.status != 200:
            text = await resp.text()
            log_error(f"Помилка очищення черг: {resp.status} - {text[:200]}")
            return False
        return True

async def add_hospital(session, admin_headers, name, address):
    hosp_data = {"name": name, "address": address, "metadata": {"phone": "", "email": ""}}
    async with session.post(f"{BASE_URL}/admin/hospitals/add", json=hosp_data, headers=admin_headers) as resp:
        if resp.status == 200:
            json_resp = await resp.json()
            return json_resp.get("hospital_id")
        else:
            text = await resp.text()
            log_error(f"Додавання лікарні невдало: {resp.status} - {text[:200]}")
            return None

async def add_staff(session, admin_headers, hospital_id, username, password, position):
    staff_data = {
        "hospital_id": hospital_id,
        "username": username,
        "email": f"{username}@hospital.com",
        "password": password,
        "position": position
    }
    async with session.post(f"{BASE_URL}/admin/staff/add", json=staff_data, headers=admin_headers) as resp:
        if resp.status == 200:
            json_resp = await resp.json()
            return json_resp.get("staff_id")
        else:
            text = await resp.text()
            log_error(f"Додавання співробітника {username} невдало: {resp.status} - {text[:200]}")
            return None

async def add_to_queue(session, user_token, hospital_id, doctor_id, room_number):
    headers = {"Authorization": f"Bearer {user_token}"}
    queue_data = {
        "hospital_id": hospital_id,
        "doctor_id": doctor_id,
        "room_number": room_number
    }
    async with session.post(f"{BASE_URL}/user/queue/add", json=queue_data, headers=headers) as resp:
        if resp.status != 200:
            text = await resp.text()
            log_error(f"Додавання в чергу невдало: {resp.status} - {text[:200]}")
            return False
        return True

async def run_test_scenario(session, tester_log, results_log):
    program_start_time = time.perf_counter()
    existing_users = []
    existing_doctors = []
    admin_headers = None
    hospitals = []
    results = []
    
    log_test("Ініціалізація тестового середовища")
    tester_log.append("Ініціалізація тестового середовища")
    if not await clear_all_tables(session):
        log_error("Неможливо очистити таблиці, завершення")
        return None
    await asyncio.sleep(0.5)
    
    log_test("Реєстрація адміністратора")
    tester_log.append("Реєстрація адміністратора")
    status = await admin_register(session, "admin", "admin@example.com", "admin123", ADMIN_CODE)
    if status != 200:
        log_error("Реєстрація адміна не вдалася, завершення")
        return None
    
    admin_token = await login(session, "admin", "admin123")
    if not admin_token:
        log_error("Не вдалося отримати токен адміна, завершення")
        return None
    
    admin_headers = {"Authorization": f"Bearer {admin_token}"}
    log_test("Адмін зареєстрований та авторизований")
    tester_log.append("Адмін зареєстрований та авторизований")
    
    for i in range(1, NUM_HOSPITALS+1):
        hosp_id = await add_hospital(session, admin_headers, f"TestHospital{i}", f"TestStreet{i}")
        if hosp_id is None:
            log_error(f"Не вдалося створити лікарню {i}, завершення")
            return None
        hospitals.append(hosp_id)
        log_test(f"Лікарню {i} створено (ID: {hosp_id})")
        tester_log.append(f"Лікарню {i} створено (ID: {hosp_id})")
        await asyncio.sleep(0.2)
    
    for target in TARGET_SIZES:
        log_test(f"Тестування для target = {target}")
        tester_log.append(f"Тестування для target = {target}")
        needed_users_total = int(target * 0.7)
        needed_doctors_total = target - needed_users_total
        needed_users_before_queue = needed_users_total - 1
        if needed_users_before_queue < 0:
            log_warn(f"target={target} занадто малий, пропускаємо")
            tester_log.append(f"target={target} занадто малий, пропускаємо")
            continue
        
        current_users_count = len(existing_users)
        if current_users_count < needed_users_before_queue:
            new_users_needed = needed_users_before_queue - current_users_count
            log_test(f"Потрібно додати {new_users_needed} нових користувачів")
            tester_log.append(f"Потрібно додати {new_users_needed} нових користувачів")
            sem_reg = asyncio.Semaphore(CONCURRENT_HTTP_REQUESTS)
            async def reg_one_user(i):
                async with sem_reg:
                    username = generate_alnum_name(f"u{target}", 8) + str(random.randint(100,999))
                    status, _ = await register_user(session, username)
                    if status == 200:
                        return username
                    return None
            tasks = [reg_one_user(i) for i in range(new_users_needed)]
            new_usernames = []
            for coro in tqdm(asyncio.as_completed(tasks), total=new_users_needed, desc="Реєстрація користувачів"):
                res = await coro
                if res is None:
                    log_error("Помилка реєстрації користувача, завершення тесту")
                    return None
                new_usernames.append(res)
            existing_users.extend(new_usernames)
            existing_users = existing_users[:needed_users_before_queue]
        else:
            existing_users = existing_users[:needed_users_before_queue]
            log_test(f"Використовуємо {len(existing_users)} існуючих користувачів")
            tester_log.append(f"Використовуємо {len(existing_users)} існуючих користувачів")
        
        current_doctors_count = len(existing_doctors)
        if current_doctors_count < needed_doctors_total:
            new_doctors_needed = needed_doctors_total - current_doctors_count
            log_test(f"Потрібно додати {new_doctors_needed} нових лікарів")
            tester_log.append(f"Потрібно додати {new_doctors_needed} нових лікарів")
            fresh_admin_token = await login(session, "admin", "admin123")
            if fresh_admin_token:
                admin_headers = {"Authorization": f"Bearer {fresh_admin_token}"}
            else:
                log_error("Не вдалося оновити токен адміна, завершення")
                return None
            new_doctors = []
            for i in tqdm(range(new_doctors_needed), desc="Реєстрація лікарів"):
                hosp_id = hospitals[(current_doctors_count + i) % len(hospitals)]
                username = generate_alnum_name(f"doc{target}", 6) + str(random.randint(100,999))
                password = "Doctor123!"
                doctor_id = await add_staff(session, admin_headers, hosp_id, username, password, "Лікар")
                if doctor_id is None:
                    log_error(f"Не вдалося створити лікаря {username}, завершення")
                    return None
                token = await login(session, username, password)
                if not token:
                    log_error(f"Не вдалося авторизувати лікаря {username}, завершення")
                    return None
                room_number = 1
                async with aiohttp.ClientSession() as temp_session:
                    headers = {"Authorization": f"Bearer {token}"}
                    room_data = {
                        "hospital_id": hosp_id,
                        "doctor_id": doctor_id,
                        "room_number": room_number,
                        "is_active": True,
                        "reason": ""
                    }
                    async with temp_session.put(f"{BASE_URL}/staff/room/status", json=room_data, headers=headers) as resp:
                        if resp.status != 200:
                            text = await resp.text()
                            log_error(f"Активація кабінету лікаря {doctor_id} невдала: {resp.status} - {text[:200]}")
                            log_error(f"Не вдалося активувати кабінет для {username}, завершення")
                            return None
                new_doctors.append({
                    "doctor_id": doctor_id,
                    "hospital_id": hosp_id,
                    "room_number": room_number,
                    "token": token,
                    "username": username
                })
                await asyncio.sleep(0.1)
            existing_doctors.extend(new_doctors)
            existing_doctors = existing_doctors[:needed_doctors_total]
        else:
            existing_doctors = existing_doctors[:needed_doctors_total]
            log_test(f"Використовуємо {len(existing_doctors)} існуючих лікарів")
            tester_log.append(f"Використовуємо {len(existing_doctors)} існуючих лікарів")
        
        if len(existing_users) < needed_users_before_queue or len(existing_doctors) < needed_doctors_total:
            log_error(f"Недостатньо акаунтів для target={target}, завершення")
            return None
        
        num_doctors_with_queues = max(1, int(round(0.03 * len(existing_doctors))))
        if num_doctors_with_queues > len(existing_doctors):
            num_doctors_with_queues = len(existing_doctors)
        doctors_for_queues = existing_doctors[:num_doctors_with_queues]
        slots_needed = 49 + (num_doctors_with_queues - 1) * 50
        if slots_needed > len(existing_users):
            log_warn(f"Недостатньо користувачів ({len(existing_users)}) для {slots_needed} місць (потрібно для {num_doctors_with_queues} лікарів з чергами)")
            tester_log.append(f"Недостатньо користувачів ({len(existing_users)}) для {slots_needed} місць (потрібно для {num_doctors_with_queues} лікарів з чергами)")
            continue
        
        log_test(f"Створюємо черги для {num_doctors_with_queues} лікарів (перший 49, інші 50)")
        tester_log.append(f"Створюємо черги для {num_doctors_with_queues} лікарів (перший 49, інші 50)")
        available_users = existing_users.copy()
        random.shuffle(available_users)
        
        async def fill_doctor_queue(doc, patient_usernames):
            sem = asyncio.Semaphore(CONCURRENT_HTTP_REQUESTS)
            async def add_one(username):
                async with sem:
                    user_token = await login(session, username, "TestPassword123!")
                    if not user_token:
                        log_error(f"Не вдалося отримати токен для {username}, завершення")
                        return False
                    success = await add_to_queue(session, user_token, doc["hospital_id"], doc["doctor_id"], doc["room_number"])
                    if not success:
                        log_error(f"Не вдалося додати {username} до черги, завершення")
                        return False
                    return True
            tasks = [add_one(u) for u in patient_usernames]
            results = await asyncio.gather(*tasks)
            return sum(results)
        
        idx = 0
        for i, doc in enumerate(doctors_for_queues):
            needed = 49 if i == 0 else 50
            patients = available_users[idx:idx+needed]
            idx += needed
            log_test(f"Заповнюю чергу лікаря {doc['username']} ({needed} пацієнтів)")
            tester_log.append(f"Заповнюю чергу лікаря {doc['username']} ({needed} пацієнтів)")
            filled = await fill_doctor_queue(doc, patients)
            if filled != needed:
                log_error(f"Лікарю {doc['username']} вдалося записати лише {filled} з {needed}, завершення")
                return None
        
        target_doctor = doctors_for_queues[0]
        new_username = generate_alnum_name(f"newu{target}", 10) + str(random.randint(1000,9999))
        new_password = "TestPassword123!"
        log_test(f"Вимірюємо час для нового користувача {new_username} (запис до {target_doctor['username']})")
        tester_log.append(f"Вимірюємо час для нового користувача {new_username} (запис до {target_doctor['username']})")
        
        start_reg = time.perf_counter()
        reg_status, reg_err = await register_user(session, new_username, new_password)
        reg_time = time.perf_counter() - start_reg
        if reg_status != 200:
            log_error(f"Реєстрація нового користувача не вдалася: {reg_status} - {reg_err}, завершення")
            return None
        
        start_login = time.perf_counter()
        user_token = await login(session, new_username, new_password)
        login_time = time.perf_counter() - start_login
        if not user_token:
            log_error("Логін нового користувача не вдався, завершення")
            return None
        
        start_add = time.perf_counter()
        add_ok = await add_to_queue(session, user_token, target_doctor["hospital_id"], target_doctor["doctor_id"], target_doctor["room_number"])
        add_time = time.perf_counter() - start_add
        if not add_ok:
            log_error("Додавання в чергу нового користувача не вдалося, завершення")
            return None
        
        avg_auth_time = (reg_time + login_time) / 2
        result_line = f"target={target}, auth_time={avg_auth_time*1000:.2f}ms, add_time={add_time*1000:.2f}ms"
        log_test(result_line)
        tester_log.append(result_line)
        results_log.append(result_line)
        results.append((target, avg_auth_time*1000, add_time*1000))
        
        log_test("Очищення всіх черг")
        tester_log.append("Очищення всіх черг")
        if not await clear_all_queues(session):
            log_error("Не вдалося очистити черги, завершення")
            return None
        await asyncio.sleep(1)
    
    program_total_time = time.perf_counter() - program_start_time
    return results, program_total_time

async def main():
    run_timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    run_folder = f"run-{run_timestamp}"
    os.makedirs(run_folder, exist_ok=True)
    
    log_info(f"Запуск тестового середовища")
    log_info(f"Broker: {BROKER_PATH}")
    log_info(f"Worker1: {WORKER1_PATH}")
    log_info(f"Worker2: {WORKER2_PATH}")
    log_info(f"Queue DB: контейнер {QUEUE_DB_CONTAINER_NAME} на порту {QUEUE_DB_PORT}")
    
    setup_worker2()
    
    if not check_queue_db_container():
        log_error("Queue DB контейнер не запущено")
        sys.exit(1)
    
    broker_log = []
    worker1_log = []
    worker2_log = []
    queue_db_log = ["Queue DB запущено в Docker контейнері"]
    tester_log = []
    results_log = []
    
    log_info("Запуск мікросервісів")
    broker_proc = await start_service(BROKER_VENV, BROKER_PATH, "BROKER", broker_log)
    if broker_proc is None:
        log_error("Не вдалося запустити BROKER")
        sys.exit(1)
    
    worker1_proc = await start_service(WORKER1_VENV, WORKER1_PATH, "WORKER1", worker1_log)
    if worker1_proc is None:
        log_error("Не вдалося запустити WORKER1")
        await stop_service(broker_proc, "BROKER")
        sys.exit(1)
    
    worker2_proc = await start_service(WORKER2_VENV, WORKER2_PATH, "WORKER2", worker2_log)
    if worker2_proc is None:
        log_error("Не вдалося запустити WORKER2")
        await stop_service(broker_proc, "BROKER")
        await stop_service(worker1_proc, "WORKER1")
        sys.exit(1)
    
    log_info("Перевірка healthcheck сервісів")
    broker_ok = await check_healthcheck("http://localhost:8000", "BROKER")
    worker1_ok = await check_healthcheck("http://localhost:8001", "WORKER1")
    worker2_ok = await check_healthcheck("http://localhost:8002", "WORKER2")
    queue_db_ok = await check_healthcheck(f"http://localhost:{QUEUE_DB_PORT}", "QUEUE_DB")
    
    log_info(f"Результати перевірки: BROKER={'доступний' if broker_ok else 'не доступний'}, WORKER1={'доступний' if worker1_ok else 'не доступний'}, WORKER2={'доступний' if worker2_ok else 'не доступний'}, QUEUE_DB={'доступний' if queue_db_ok else 'не доступний'}")
    
    if not (broker_ok and worker1_ok and worker2_ok and queue_db_ok):
        log_error("Не всі сервіси доступні")
        log_info("Зупинка всіх процесів")
        await stop_service(broker_proc, "BROKER")
        await stop_service(worker1_proc, "WORKER1")
        await stop_service(worker2_proc, "WORKER2")
        sys.exit(1)
    
    log_info("Всі сервіси успішно запущено та доступні")
    log_info("Запуск тестового сценарію")
    
    connector = aiohttp.TCPConnector(limit=CONCURRENT_HTTP_REQUESTS)
    async with aiohttp.ClientSession(connector=connector) as session:
        test_result = await run_test_scenario(session, tester_log, results_log)
    
    if test_result is None:
        log_error("Тестування не вдалося")
        results = None
        program_total_time = 0
    else:
        results, program_total_time = test_result
    
    log_info("Зупинка всіх сервісів")
    await stop_service(broker_proc, "BROKER")
    await stop_service(worker1_proc, "WORKER1")
    await stop_service(worker2_proc, "WORKER2")
    
    log_info("Збереження результатів")
    log_file_path = os.path.join(run_folder, f"results-{run_timestamp}.txt")
    with open(log_file_path, 'w', encoding='utf-8') as f:
        f.write("Логи тестування\n")
        f.write("=" * 50 + "\n\n")
        f.write("Логи запуску середовища та результати замірів:\n")
        f.write("-" * 50 + "\n")
        for line in tester_log:
            f.write(f"{line}\n")
        f.write("\n")
        f.write("Результати замірів часу:\n")
        f.write("-" * 50 + "\n")
        for line in results_log:
            f.write(f"{line}\n")
        f.write("\n")
        f.write(f"Загальний час виконання: {program_total_time:.2f} секунд\n")
        f.write("\n\n")
        f.write("Логи мікросервісів:\n")
        f.write("=" * 50 + "\n\n")
        f.write("BROKER LOGS:\n")
        f.write("-" * 30 + "\n")
        for line in broker_log:
            f.write(f"{line}\n")
        f.write("\n\nWORKER1 LOGS:\n")
        f.write("-" * 30 + "\n")
        for line in worker1_log:
            f.write(f"{line}\n")
        f.write("\n\nWORKER2 LOGS:\n")
        f.write("-" * 30 + "\n")
        for line in worker2_log:
            f.write(f"{line}\n")
        f.write("\n\nQUEUE_DB LOGS (Docker контейнер):\n")
        f.write("-" * 30 + "\n")
        for line in queue_db_log:
            f.write(f"{line}\n")
    
    log_info(f"Логи збережено у файл {log_file_path}")
    
    if results:
        table_data = []
        for r in results:
            table_data.append([r[0], f"{r[1]:.2f}", f"{r[2]:.2f}"])
        print("\n" + tabulate(table_data, headers=["Target", "Середній час авторизації (мс)", "Запис у чергу (мс)"], tablefmt="grid"))
        log_info(f"Загальний час виконання програми: {program_total_time:.2f} секунд")
        
        sizes = [r[0] for r in results]
        auth_times = [r[1] for r in results]
        add_times = [r[2] for r in results]
        plt.figure(figsize=(12, 6))
        plt.plot(sizes, auth_times, marker='o', label='Середній час авторизації (реєстрація+логін)/2')
        plt.plot(sizes, add_times, marker='s', label='Запис у чергу')
        plt.xlabel("Загальна кількість акаунтів (користувачі + лікарі)")
        plt.ylabel("Час (мс)")
        plt.title("Час операцій для нового користувача\n(3% лікарів з чергами, очищення черг після кожного тесту)")
        plt.legend()
        plt.grid(True)
        graph_path = os.path.join(run_folder, f"graph-{run_timestamp}.png")
        plt.savefig(graph_path)
        log_info(f"Графік збережено у файл {graph_path}")
        plt.show()
    
    log_info("Програма завершена")

if __name__ == "__main__":
    asyncio.run(main())