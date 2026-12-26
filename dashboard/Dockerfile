# Image légère : réutilise python:3.12-slim (déjà présente pour le simulateur), sans étape Node.
FROM python:3.12-slim
WORKDIR /srv
ENV PYTHONUNBUFFERED=1
COPY dashboard/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY dashboard/app.py dashboard/index.html ./
COPY referentiel ./referentiel
EXPOSE 8000
CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8000"]
