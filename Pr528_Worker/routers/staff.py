from fastapi import APIRouter, HTTPException, status, Depends, Request
from datetime import datetime
import asyncio
import json
from models import RoomStatusUpdateRequest, StaffCompleteRequest, UserResponse
from helpers import logger, config
from database import a_getconn, a_putconn
import aiohttp

class StaffRouter:
    def __init__(self, app, get_current_staff, connection_pool, manager):
        self.app = app
        self.get_current_staff = get_current_staff
        self.connection_pool = connection_pool
        self.manager = manager
        self.router = APIRouter(prefix="/staff", tags=["staff"])
        @self.router.get("/home")
        async def staff_home_page(request: Request, current_staff: dict = Depends(self.get_current_staff)):
            return {"message": "stub"}
        @self.router.get("/me", response_model=UserResponse)
        async def get_current_staff_profile(current_staff: dict = Depends(self.get_current_staff)):
            logger.log(f"Запит профілю поточного співробітника {current_staff['username']}", "INFO")
            return current_staff
        @self.router.put("/room/status")
        async def update_room_status_staff(status_data: RoomStatusUpdateRequest, current_staff: dict = Depends(self.get_current_staff)):
            if current_staff["hospital_id"] != status_data.hospital_id or current_staff["id"] != status_data.doctor_id:
                logger.log(f"Співробітник {current_staff['username']} не має доступу до цього кабінету", "WARN")
                raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="You don't have access to this room")
            queue_db_host = config.get('QUEUE_DB_HOST')
            queue_db_port = config.get('QUEUE_DB_PORT')
            async with aiohttp.ClientSession() as session:
                payload = status_data.dict()
                async with session.put(f"http://{queue_db_host}:{queue_db_port}/queue-db/room/status", json=payload, timeout=5) as resp:
                    if resp.status == 200:
                        return {"message": "Room status updated successfully"}
                    else:
                        error_text = await resp.text()
                        logger.log(f"Помилка оновлення статусу в queue-db: {error_text}", "ERROR")
                        raise HTTPException(status_code=resp.status, detail=error_text)
        @self.router.get("/room/status")
        async def get_my_room_status(room_number: int, current_staff: dict = Depends(self.get_current_staff)):
            logger.log(f"Співробітник {current_staff['username']} запитує статус свого кабінету {room_number}", "INFO")
            queue_db_host = config.get('QUEUE_DB_HOST')
            queue_db_port = config.get('QUEUE_DB_PORT')
            async with aiohttp.ClientSession() as session:
                async with session.get(f"http://{queue_db_host}:{queue_db_port}/queue-db/room/status", params={"hospital_id": current_staff["hospital_id"], "doctor_id": current_staff["id"], "room_number": room_number}, timeout=5) as resp:
                    if resp.status == 200:
                        return await resp.json()
                    else:
                        error_text = await resp.text()
                        logger.log(f"Помилка отримання статусу з queue-db: {error_text}", "ERROR")
                        raise HTTPException(status_code=resp.status, detail=error_text)
        @self.router.get("/queue/all")
        async def get_full_queue(doctor_id: int, room_number: int, current_staff: dict = Depends(self.get_current_staff)):
            logger.log(f"Співробітник {current_staff['username']} запитує повну чергу для кабінету {room_number}", "INFO")
            queue_db_host = config.get('QUEUE_DB_HOST')
            queue_db_port = config.get('QUEUE_DB_PORT')
            async with aiohttp.ClientSession() as session:
                async with session.get(f"http://{queue_db_host}:{queue_db_port}/queue-db/queue/all", params={"hospital_id": current_staff["hospital_id"], "doctor_id": current_staff["id"], "room_number": room_number}, timeout=5) as resp:
                    if resp.status == 200:
                        queue_data = await resp.json()
                        queue_items = queue_data.get("queue", [])
                        result = []
                        pg_conn = None
                        try:
                            pg_conn = await a_getconn()
                            with pg_conn.cursor() as pg_cursor:
                                for item in queue_items:
                                    user_id = item["user_id"]
                                    pg_cursor.execute("SELECT username FROM Accounts WHERE id = %s", (user_id,))
                                    user = pg_cursor.fetchone()
                                    username = user[0] if user else "Unknown"
                                    result.append({
                                        "queue_id": item["queue_id"],
                                        "position": item["position"],
                                        "user_id": user_id,
                                        "username": username,
                                        "created_at": item["created_at"],
                                        "estimated_wait_minutes": (item["position"] - 1) * 10
                                    })
                        finally:
                            await a_putconn(pg_conn)
                        return {"queue": result, "total": len(result)}
                    else:
                        error_text = await resp.text()
                        logger.log(f"Помилка отримання черги з queue-db: {error_text}", "ERROR")
                        raise HTTPException(status_code=resp.status, detail=error_text)
        @self.router.get("/patients/{patient_id}/history")
        async def get_patient_history(patient_id: int, current_user: dict = Depends(self.get_current_staff)):
            logger.log(f"Співробітник {current_user['username']} запитує історію пацієнта {patient_id}", "INFO")
            conn = None
            try:
                conn = await a_getconn()
                with conn.cursor() as cursor:
                    cursor.execute("SELECT a.username, a.email, p.medical_history FROM patients p JOIN Accounts a ON p.account_id = a.id WHERE p.id = %s", (patient_id,))
                    patient = cursor.fetchone()
                    if not patient: raise HTTPException(status_code=404, detail="Patient not found")
                    username, email, medical_history = patient
                    return {"patient_id": patient_id, "username": username, "email": email, "history": medical_history if medical_history else []}
            except Exception as e:
                logger.log(f"Помилка отримання історії пацієнта: {str(e)}", "ERROR")
                raise HTTPException(status_code=500, detail=f"Error getting patient history: {str(e)}")
            finally:
                await a_putconn(conn)
        @self.router.post("/queue/remove_first")
        async def remove_first_from_queue(request: StaffCompleteRequest, current_user: dict = Depends(self.get_current_staff)):
            logger.log(f"Співробітник {current_user['username']} завершує прийом пацієнта", "INFO")
            if current_user["hospital_id"] != request.hospital_id:
                raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="You can only manage queues for your own hospital.")
            queue_db_host = config.get('QUEUE_DB_HOST')
            queue_db_port = config.get('QUEUE_DB_PORT')
            async with aiohttp.ClientSession() as session:
                payload = {"hospital_id": request.hospital_id, "doctor_id": request.doctor_id, "room_number": request.room_number}
                async with session.post(f"http://{queue_db_host}:{queue_db_port}/queue-db/queue/remove_first", json=payload, timeout=5) as resp:
                    if resp.status != 200:
                        error_text = await resp.text()
                        logger.log(f"Помилка видалення першого з черги в queue-db: {error_text}", "ERROR")
                        raise HTTPException(status_code=resp.status, detail=error_text)
                    data = await resp.json()
                    queue_id = data["queue_id"]
                    user_id = data["user_id"]
            pg_conn = None
            try:
                pg_conn = await a_getconn()
                with pg_conn.cursor() as pg_cursor:
                    pg_cursor.execute("SELECT id FROM patients WHERE account_id = %s", (user_id,))
                    patient = pg_cursor.fetchone()
                    patient_id = patient[0] if patient else None
                    if not patient:
                        pg_cursor.execute("INSERT INTO patients (account_id, medical_history) VALUES (%s, %s) RETURNING id", (user_id, '[]'))
                        patient_id = pg_cursor.fetchone()[0]
                    visit_record = {"date": datetime.utcnow().isoformat(), "hospital_id": request.hospital_id, "doctor_id": request.doctor_id, "room_number": request.room_number, "notes": request.visit_notes, "diagnosis": request.diagnosis, "prescription": request.prescription}
                    pg_cursor.execute("UPDATE patients SET medical_history = medical_history || %s WHERE id = %s", (json.dumps([visit_record]), patient_id))
                    pg_conn.commit()
            finally:
                await a_putconn(pg_conn)
            asyncio.create_task(self.manager.broadcast_queue_update(request.hospital_id, request.doctor_id, {
                "type": "queue_updated",
                "hospital_id": request.hospital_id,
                "doctor_id": request.doctor_id,
                "room_number": request.room_number,
                "action": "completed"
            }))
            logger.log(f"Прийом пацієнта завершено, оновлення черги надіслано", "INFO")
            return {"message": "Appointment completed successfully", "queue_id": queue_id}