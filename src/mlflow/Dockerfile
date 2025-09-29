# Use an official Python runtime as a parent image
FROM python:3.10.16-slim-bookworm

# Set the working directory in the container
WORKDIR /app

# Copy the requirements file into the container at /app
COPY requirements.txt /app/requirements.txt

# Install dependencies
RUN pip install -r /app/requirements.txt

# Copy the rest of the application
COPY . .

# Set the command to run your application
EXPOSE 5500