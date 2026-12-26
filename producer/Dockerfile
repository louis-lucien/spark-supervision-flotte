FROM python:3.12-slim
WORKDIR /srv
ENV PYTHONUNBUFFERED=1
COPY producer/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY producer/producer.py .
COPY referentiel ./referentiel
CMD ["python", "producer.py"]
