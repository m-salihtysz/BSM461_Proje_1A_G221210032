FROM python:3.12-slim
RUN pip install --no-cache-dir fastapi==0.115.5 uvicorn==0.32.1 pymongo==4.10.1 elasticsearch==8.15.1
WORKDIR /portal
COPY app.py index.html ./
CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8000"]
