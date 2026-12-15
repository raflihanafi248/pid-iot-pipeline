FROM python:3.11-slim
WORKDIR /api
ENV PYTHONUNBUFFERED=1
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY main.py .
# Jalan sebagai user biasa (bukan root)
RUN useradd --create-home apiuser
USER apiuser
EXPOSE 8000
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]
