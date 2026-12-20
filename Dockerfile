FROM python:3.13-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY requirements.txt ./requirements.txt
RUN python -m pip install --no-cache-dir -r requirements.txt

COPY omega_rooms ./omega_rooms
COPY tests ./tests

EXPOSE 8000

CMD ["uvicorn", "omega_rooms.main:app", "--host", "0.0.0.0", "--port", "8000"]
