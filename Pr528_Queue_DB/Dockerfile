FROM python:3.10-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY database.py main.py ./
COPY .env* ./
EXPOSE 8003
CMD ["python", "main.py"]