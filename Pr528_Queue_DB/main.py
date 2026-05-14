import asyncio
import socket
import psutil
import logging
import os
from logging.handlers import RotatingFileHandler
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse
import uvicorn
from database import (
    init_tokens_db, add_token, get_token, delete_token, delete_tokens_by_sub, cleanup_expired_tokens,
    setup_hospital_sqlite_db, delete_hospital_sqlite_db,
    add_doctor_to_sqlite, remove_doctor_from_sqlite,
    update_room_status, get_rooms_status, get_doctor_rooms,
    add_to_queue, remove_from_queue, get_queue_position,
    get_full_queue, remove_first_from_queue, get_queue_record_by_id,
    clear_all_queue_data
)
from datetime import datetime
import json
from dotenv import load_dotenv

load_dotenv()

TOKEN_TTL_SECONDS = int(os.getenv('TOKEN_TTL_SECONDS', 3600))

LOG_DIR = "logs"
if not os.path.exists(LOG_DIR):
    os.makedirs(LOG_DIR)

logger = logging.getLogger("queue_db")
logger.setLevel(logging.INFO)
handler = RotatingFileHandler(os.path.join(LOG_DIR, "queue-db.log"), maxBytes=10*1024*1024, backupCount=5, encoding='utf-8')
handler.setFormatter(logging.Formatter('%(asctime)s - %(levelname)s - %(message)s'))
logger.addHandler(handler)

def log(message, level="INFO"):
    prefix_map = {"INFO": "[INFO]   ", "ERROR": "[ERROR]  ", "WARN": "[WARN]   "}
    prefix = prefix_map.get(level, f"[{level}]  ")
    formatted = f"{prefix}{message}"
    print(formatted)
    if level == "ERROR":
        logger.error(formatted)
    elif level == "WARN":
        logger.warning(formatted)
    else:
        logger.info(formatted)

app = FastAPI()
init_tokens_db()

@app.get("/healthcheck")
async def healthcheck():
    cpu_load = psutil.cpu_percent(interval=0.1)
    ram_load = psutil.virtual_memory().percent
    log("Отримано healthcheck запит", "INFO")
    return {
        "Type": "queue-db",
        "cpu": f"{int(cpu_load):03d}",
        "ram": f"{int(ram_load):03d}",
        "gpu": "000"
    }

@app.post("/queue-db/token/add")
async def api_add_token(request: Request):
    log(f"Отримано запит на додавання токена", "INFO")
    data = await request.json()
    jti = data.get("jti")
    sub = data.get("sub")
    token = data.get("token")
    if not all([jti, sub, token]):
        log("Помилка: відсутні обов'язкові поля", "ERROR")
        raise HTTPException(status_code=400, detail="Missing required fields: jti, sub, token")
    add_token(jti, sub, token, TOKEN_TTL_SECONDS)
    log(f"Токен {jti} для користувача {sub} додано", "INFO")
    return JSONResponse({"status": "added"})

@app.get("/queue-db/token/{jti}")
async def api_get_token(jti: str):
    log(f"Отримано запит на отримання токена {jti}", "INFO")
    token_record = get_token(jti)
    if not token_record:
        log(f"Токен {jti} не знайдено", "WARN")
        raise HTTPException(status_code=404, detail="Token not found")
    return JSONResponse(token_record)

@app.delete("/queue-db/token/{jti}")
async def api_delete_token(jti: str):
    log(f"Отримано запит на видалення токена {jti}", "INFO")
    deleted = delete_token(jti)
    if not deleted:
        log(f"Токен {jti} не знайдено", "WARN")
        raise HTTPException(status_code=404, detail="Token not found")
    log(f"Токен {jti} видалено", "INFO")
    return JSONResponse({"status": "deleted"})

@app.delete("/queue-db/token/user/{sub}")
async def api_delete_user_tokens(sub: str):
    log(f"Отримано запит на видалення всіх токенів користувача {sub}", "INFO")
    deleted = delete_tokens_by_sub(sub)
    log(f"Видалено {deleted} токенів для {sub}", "INFO")
    return JSONResponse({"status": "deleted", "count": deleted})

@app.post("/queue-db/token/validate")
async def api_validate_token(request: Request):
    log(f"Отримано запит на валідацію токена", "INFO")
    data = await request.json()
    jti = data.get("jti")
    if not jti:
        log("Помилка: відсутнє поле jti", "ERROR")
        raise HTTPException(status_code=400, detail="Missing jti")
    token_record = get_token(jti)
    if not token_record:
        log(f"Токен {jti} не знайдено", "WARN")
        return JSONResponse({"valid": False, "reason": "token_not_found"})
    expires_at = datetime.fromisoformat(token_record["expires_at"])
    if expires_at < datetime.utcnow():
        delete_token(jti)
        log(f"Токен {jti} прострочено, видалено", "INFO")
        return JSONResponse({"valid": False, "reason": "token_expired"})
    log(f"Токен {jti} валідний", "INFO")
    return JSONResponse({"valid": True, "sub": token_record["sub"], "token": token_record["token"]})

@app.post("/queue-db/token/cleanup")
async def api_cleanup_tokens():
    log("Отримано запит на очищення прострочених токенів", "INFO")
    deleted = cleanup_expired_tokens()
    log(f"Очищено {deleted} токенів", "INFO")
    return JSONResponse({"status": "cleaned", "deleted": deleted})

@app.post("/queue-db/hospitals/create")
async def api_create_hospital(request: Request):
    log("Отримано запит на створення лікарні", "INFO")
    data = await request.json()
    hospital_id = data.get("hospital_id")
    hospital_name = data.get("hospital_name")
    doctors = data.get("doctors", [])
    if hospital_id is None or not hospital_name:
        log("Помилка: відсутні hospital_id або hospital_name", "ERROR")
        raise HTTPException(status_code=400, detail="Missing hospital_id or hospital_name")
    try:
        setup_hospital_sqlite_db(hospital_id, hospital_name, doctors)
        log(f"Лікарню {hospital_name} (ID {hospital_id}) створено", "INFO")
        return JSONResponse({"status": "created"})
    except Exception as e:
        log(f"Помилка створення лікарні: {e}", "ERROR")
        raise HTTPException(status_code=500, detail=str(e))

@app.delete("/queue-db/hospitals/remove")
async def api_remove_hospital(request: Request):
    log("Отримано запит на видалення лікарні", "INFO")
    data = await request.json()
    hospital_id = data.get("hospital_id")
    if hospital_id is None:
        log("Помилка: відсутній hospital_id", "ERROR")
        raise HTTPException(status_code=400, detail="Missing hospital_id")
    try:
        delete_hospital_sqlite_db(hospital_id)
        log(f"Лікарню ID {hospital_id} видалено", "INFO")
        return JSONResponse({"status": "removed"})
    except Exception as e:
        log(f"Помилка видалення лікарні: {e}", "ERROR")
        raise HTTPException(status_code=500, detail=str(e))

@app.post("/queue-db/doctor/add")
async def api_add_doctor(request: Request):
    log("Отримано запит на додавання лікаря", "INFO")
    data = await request.json()
    hospital_id = data.get("hospital_id")
    doctor_id = data.get("doctor_id")
    if hospital_id is None or doctor_id is None:
        log("Помилка: відсутні hospital_id або doctor_id", "ERROR")
        raise HTTPException(status_code=400, detail="Missing hospital_id or doctor_id")
    try:
        add_doctor_to_sqlite(hospital_id, doctor_id)
        log(f"Лікаря ID {doctor_id} додано до лікарні {hospital_id}", "INFO")
        return JSONResponse({"status": "added"})
    except Exception as e:
        log(f"Помилка додавання лікаря: {e}", "ERROR")
        raise HTTPException(status_code=500, detail=str(e))

@app.delete("/queue-db/doctor/remove")
async def api_remove_doctor(request: Request):
    log("Отримано запит на видалення лікаря", "INFO")
    data = await request.json()
    hospital_id = data.get("hospital_id")
    doctor_id = data.get("doctor_id")
    if hospital_id is None or doctor_id is None:
        log("Помилка: відсутні hospital_id або doctor_id", "ERROR")
        raise HTTPException(status_code=400, detail="Missing hospital_id or doctor_id")
    try:
        remove_doctor_from_sqlite(hospital_id, doctor_id)
        log(f"Лікаря ID {doctor_id} видалено з лікарні {hospital_id}", "INFO")
        return JSONResponse({"status": "removed"})
    except Exception as e:
        log(f"Помилка видалення лікаря: {e}", "ERROR")
        raise HTTPException(status_code=500, detail=str(e))

@app.put("/queue-db/room/status")
async def api_update_room_status(request: Request):
    log("Отримано запит на оновлення статусу кабінету", "INFO")
    data = await request.json()
    hospital_id = data.get("hospital_id")
    doctor_id = data.get("doctor_id")
    room_number = data.get("room_number")
    is_active = data.get("is_active")
    reason = data.get("reason", "")
    if None in [hospital_id, doctor_id, room_number, is_active]:
        log("Помилка: відсутні обов'язкові поля", "ERROR")
        raise HTTPException(status_code=400, detail="Missing required fields")
    try:
        success = update_room_status(hospital_id, doctor_id, room_number, is_active, reason)
        if not success:
            log(f"Кабінет {room_number} не знайдено", "WARN")
            raise HTTPException(status_code=404, detail="Room not found")
        log(f"Статус кабінету {room_number} (лікар {doctor_id}) оновлено: активний={is_active}", "INFO")
        return JSONResponse({"status": "updated"})
    except HTTPException:
        raise
    except Exception as e:
        log(f"Помилка оновлення статусу: {e}", "ERROR")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/queue-db/rooms/status")
async def api_get_rooms_status(hospital_id: int):
    log(f"Отримано запит на отримання статусів всіх кабінетів лікарні {hospital_id}", "INFO")
    try:
        rooms = get_rooms_status(hospital_id)
        log(f"Повернено {len(rooms)} записів", "INFO")
        return JSONResponse(rooms)
    except Exception as e:
        log(f"Помилка отримання статусів: {e}", "ERROR")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/queue-db/doctor/rooms")
async def api_get_doctor_rooms(hospital_id: int, doctor_id: int):
    log(f"Отримано запит на отримання кабінетів лікаря {doctor_id} в лікарні {hospital_id}", "INFO")
    try:
        rooms = get_doctor_rooms(hospital_id, doctor_id)
        log(f"Повернено {len(rooms)} кабінетів", "INFO")
        return JSONResponse(rooms)
    except Exception as e:
        log(f"Помилка отримання кабінетів: {e}", "ERROR")
        raise HTTPException(status_code=500, detail=str(e))

@app.post("/queue-db/queue/add")
async def api_add_to_queue(request: Request):
    log("Отримано запит на додавання до черги", "INFO")
    data = await request.json()
    hospital_id = data.get("hospital_id")
    doctor_id = data.get("doctor_id")
    room_number = data.get("room_number")
    user_id = data.get("user_id")
    if None in [hospital_id, doctor_id, room_number, user_id]:
        log("Помилка: відсутні обов'язкові поля", "ERROR")
        raise HTTPException(status_code=400, detail="Missing required fields")
    try:
        queue_id = add_to_queue(hospital_id, doctor_id, room_number, user_id)
        if queue_id is None:
            log("Користувач вже в черзі або база лікарні відсутня", "WARN")
            raise HTTPException(status_code=400, detail="User already in queue or hospital DB missing")
        position_info = get_queue_position(hospital_id, doctor_id, room_number, user_id)
        log(f"Користувача {user_id} додано до черги (ID {queue_id}), позиція {position_info['position']}", "INFO")
        return JSONResponse({"queue_id": queue_id, "queue_length": position_info["queue_length"]})
    except HTTPException:
        raise
    except Exception as e:
        log(f"Помилка додавання до черги: {e}", "ERROR")
        raise HTTPException(status_code=500, detail=str(e))

@app.delete("/queue-db/queue/remove")
async def api_remove_from_queue(request: Request):
    log("Отримано запит на видалення з черги", "INFO")
    data = await request.json()
    hospital_id = data.get("hospital_id")
    doctor_id = data.get("doctor_id")
    room_number = data.get("room_number")
    user_id = data.get("user_id")
    if None in [hospital_id, doctor_id, room_number, user_id]:
        log("Помилка: відсутні обов'язкові поля", "ERROR")
        raise HTTPException(status_code=400, detail="Missing required fields")
    try:
        removed = remove_from_queue(hospital_id, doctor_id, room_number, user_id)
        if not removed:
            log("Користувача не знайдено в черзі", "WARN")
            raise HTTPException(status_code=404, detail="User not found in queue")
        log(f"Користувача {user_id} видалено з черги", "INFO")
        return JSONResponse({"status": "removed"})
    except HTTPException:
        raise
    except Exception as e:
        log(f"Помилка видалення з черги: {e}", "ERROR")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/queue-db/queue/position")
async def api_get_queue_position(hospital_id: int, doctor_id: int, room_number: int, user_id: int):
    log(f"Отримано запит позиції в черзі для користувача {user_id}", "INFO")
    try:
        position_info = get_queue_position(hospital_id, doctor_id, room_number, user_id)
        if position_info["position"] == -1:
            log("Користувача не знайдено в черзі", "WARN")
            raise HTTPException(status_code=404, detail="User not found in queue")
        log(f"Позиція {position_info['position']} з {position_info['queue_length']}", "INFO")
        return JSONResponse(position_info)
    except HTTPException:
        raise
    except Exception as e:
        log(f"Помилка отримання позиції: {e}", "ERROR")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/queue-db/queue/all")
async def api_get_full_queue(hospital_id: int, doctor_id: int, room_number: int):
    log(f"Отримано запит повної черги (лікарня {hospital_id}, лікар {doctor_id}, кабінет {room_number})", "INFO")
    try:
        queue = get_full_queue(hospital_id, doctor_id, room_number)
        log(f"Повернено {len(queue)} записів черги", "INFO")
        return JSONResponse({"queue": queue, "total": len(queue)})
    except Exception as e:
        log(f"Помилка отримання черги: {e}", "ERROR")
        raise HTTPException(status_code=500, detail=str(e))

@app.post("/queue-db/queue/remove_first")
async def api_remove_first_from_queue(request: Request):
    log("Отримано запит на видалення першого з черги", "INFO")
    data = await request.json()
    hospital_id = data.get("hospital_id")
    doctor_id = data.get("doctor_id")
    room_number = data.get("room_number")
    if None in [hospital_id, doctor_id, room_number]:
        log("Помилка: відсутні обов'язкові поля", "ERROR")
        raise HTTPException(status_code=400, detail="Missing required fields")
    try:
        result = remove_first_from_queue(hospital_id, doctor_id, room_number)
        if result is None:
            log("Черга порожня", "WARN")
            raise HTTPException(status_code=404, detail="Queue is empty")
        log(f"Видалено запис черги ID {result['queue_id']}, користувач {result['user_id']}", "INFO")
        return JSONResponse(result)
    except HTTPException:
        raise
    except Exception as e:
        log(f"Помилка видалення першого з черги: {e}", "ERROR")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/queue-db/queue/user/{queue_id}")
async def api_get_queue_record(queue_id: int, hospital_id: int, doctor_id: int, room_number: int):
    log(f"Отримано запит на отримання запису черги ID {queue_id}", "INFO")
    try:
        record = get_queue_record_by_id(hospital_id, doctor_id, room_number, queue_id)
        if record is None:
            log("Запис черги не знайдено", "WARN")
            raise HTTPException(status_code=404, detail="Queue record not found")
        return JSONResponse(record)
    except HTTPException:
        raise
    except Exception as e:
        log(f"Помилка отримання запису черги: {e}", "ERROR")
        raise HTTPException(status_code=500, detail=str(e))

@app.post("/queue-db/admin/clear-all")
async def api_clear_all():
    log("Отримано запит на повне очищення всіх даних", "WARN")
    try:
        clear_all_queue_data()
        log("Всі дані черг очищено", "INFO")
        return JSONResponse({"message": "All queue data cleared"})
    except Exception as e:
        log(f"Помилка очищення: {e}", "ERROR")
        raise HTTPException(status_code=500, detail=str(e))

@app.post("/queue-db/admin/clear-all-queues")
async def api_clear_all_queues():
    log("Отримано запит на очищення всіх черг", "WARN")
    try:
        clear_all_queue_data()
        log("Всі черги очищено", "INFO")
        return JSONResponse({"message": "All queues cleared"})
    except Exception as e:
        log(f"Помилка очищення черг: {e}", "ERROR")
        raise HTTPException(status_code=500, detail=str(e))

async def periodic_cleanup(interval_seconds: int):
    while True:
        await asyncio.sleep(interval_seconds)
        deleted = cleanup_expired_tokens()
        if deleted > 0:
            log(f"Очищено {deleted} застарілих токенів", "INFO")

if __name__ == "__main__":
    log("Запуск queue-db сервера на порту 8003", "INFO")
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    loop.create_task(periodic_cleanup(300))
    uvicorn.run(app, host="0.0.0.0", port=8003, log_level="warning")