# Use the official Airflow image as the base images
FROM apache/airflow:2.10.5

# Create models directory and set ownership
USER root
RUN mkdir -p /app/models 

# Copy requirements file in the proper location
COPY requirements.txt /tmp/requirements.txt

# Install Python packages as the 'airflow' user (per Airflow guidelines)
USER airflow
RUN pip install -r /tmp/requirements.txt