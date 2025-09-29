import json
import logging
import os
import random
import time
import signal
from typing import Dict, Any, Optional
from datetime import datetime, timezone, timedelta
from random import randint

from confluent_kafka import Producer
from dotenv import load_dotenv
from faker import Faker
from jsonschema import validate, ValidationError, FormatChecker

# Configure logging
logging.basicConfig(
    format="%(asctime)s - %(levelname)s - %(module)s - %(message)s", # time, name, module, message
    level=logging.INFO # set log level to info
)
logger = logging.getLogger(__name__)

# Load environment variables
load_dotenv(dotenv_path="../.env") # load from parent directory

# Faker instance for generating random data
fake = Faker()

# JSON Schema for transaction validation
TRANSACTION_SCHEMA = {
    "type": "object",
    "properties": {
        "transaction_id": {"type": "string"},
        "user_id": {"type": "number", "minimum": 1000, "maximum": 9999},
        "amount": {"type": "number", "minimum": 0.01, "maximum": 100000},
        "currency": {"type": "string", "pattern": "^[A-Z]{3}$"},
        "merchant": {"type": "string"},
        "timestamp": {
            "type": "string",
            "format": "date-time"
        },
        "location": {"type": "string", "pattern": "^[A-Z]{2}$"},
        "is_fraud": {"type": "integer", "minimum": 0, "maximum": 1}
    },
    "required": ["transaction_id", "user_id", "amount", "currency", "timestamp", 'is_fraud']
}


class TransactionProducer:
    def __init__(self):
        # Load configuration to Kafka Server from environment variables
        self.bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092") # Default to localhost
        self.kafka_username = os.getenv("KAFKA_USERNAME") # username 
        self.kafka_password = os.getenv("KAFKA_PASSWORD") # password 
        self.topic = os.getenv("KAFKA_TOPIC", "transactions") # kafka topic (data stream channel)
        self.running = False # Control flag for graceful shutdown

        # Producer configuration for Confluent Kafka
        self.producer_config = {
            "bootstrap.servers": self.bootstrap_servers, # Kafka broker address
            "client.id": "transaction-producer", # Client identifier
            "compression.type": "gzip", # Compress messages to save bandwidth
            "linger.ms": 5, # Wait up to 5ms before sending batch
            "batch.size": 16384, # 16KB batch size
        }

        # if environment variables are correctly setted up then update the enhance config 
        if self.kafka_username and self.kafka_password:
            self.producer_config.update({
                "security.protocol": "SASL_SSL", # ads-hoc security 
                "sasl.mechanism": "PLAIN", # 
                "sasl.username": self.kafka_username,
                "sasl.password": self.kafka_password,
            })
        else:
            self.producer_config["security.protocol"] = "PLAINTEXT" # just write down plain text 

        # initialize Kafka Producer correctly 
        try:
            self.producer = Producer(self.producer_config) # use the bult in OOP schema 
            logger.info("Confluent Kafka Producer initialized successfully.")
        except Exception as e:
            logger.error(f"Failed to initialize Confluent Kafka Producer: {str(e)}")
            raise e

        # set anomalies patterns generation (fraud transactions)  
        self.compromised_users = set(random.sample(range(1000, 9999), 50))  # 0.5% of users already did fraud transactions 
        self.high_risk_merchants = ['QuickCash', 'GlobalDigital', 'FastMoneyX'] # high-risk merchants features 
        self.fraud_pattern_weights = {
            'account_takeover': 0.4,  # appears in 40% of fraud cases
            'card_testing': 0.3,  # appears in 30% of fraud cases
            'merchant_collusion': 0.2,  # appears in 20% of fraud cases
            'geo_anomaly': 0.1  # appears in 10% of fraud cases
        }

        # Configure graceful shutdown method 
        signal.signal(signal.SIGINT, self.shutdown)  # when ctrl+c is pressed
        signal.signal(signal.SIGTERM, self.shutdown) # when other termination signal is sent

    def validate_transaction(self, transaction: Dict[str, Any]) -> bool:
        """Validate transaction against JSON schema with date-time checking"""
        try:
            validate(
                instance=transaction,
                schema=TRANSACTION_SCHEMA,
                format_checker=FormatChecker()
            )
            return True
        except ValidationError as e:
            logger.error(f"Invalid transaction Schema: {e.message}")
            return False

    def generate_transaction(self) -> Optional[Dict[str, Any]]:
        """Generate transaction with 1-2% (at most) fraud rate using realistic patterns"""

        # Base transaction structure
        transaction = {
            "transaction_id": fake.uuid4(),
            "user_id": randint(1000, 9999),
            "amount": round(fake.pyfloat(min_value=0.01, max_value=10000), 2),  # Reduced max to $10k
            "currency": "USD",
            "merchant": fake.company(),
            "timestamp": (datetime.now(timezone.utc) +
                         timedelta(seconds=random.randint(-300, 300))).isoformat(),
            "location": fake.country_code(),
            "is_fraud": 0  # Uncommented fraud field
        }

        # Now we want to labal fraudolent transaction based on realistic patterns 
        # Realistic fraud patterns (1.5% base rate ±0.5%)
        is_fraud = 0
        amount = transaction['amount']
        user_id = transaction['user_id']
        merchant = transaction['merchant']

        # Pattern 1: Account takeover (0.6% of total transactions)
        if user_id in self.compromised_users and amount > 500:
            if random.random() < 0.3:  # 30% chance of fraud in compromised accounts
                is_fraud = 1
                transaction['amount'] = random.uniform(500, 5000)  # Typical takeover amounts
                transaction['merchant'] = random.choice(self.high_risk_merchants)

        # Pattern 2: Card testing (0.45% of total)
        if not is_fraud and amount < 2.0:
            # Simulate rapid small transactions (every 10th user in testing mode)
            if user_id % 1000 == 0 and random.random() < 0.25:
                is_fraud = 1
                transaction['amount'] = round(random.uniform(0.01, 2.0), 2)
                transaction['location'] = 'US'  # Consistent testing location

        # Pattern 3: Merchant collusion (0.3% of total)
        if not is_fraud and merchant in self.high_risk_merchants:
            if amount > 300 and random.random() < 0.15:
                is_fraud = 1
                transaction['amount'] = random.uniform(300, 1500)

        # Pattern 4: Geographic anomalies (0.15% of total)
        if not is_fraud:
            # Simulate location change without actual state tracking
            if user_id % 500 == 0 and random.random() < 0.1:
                is_fraud = 1
                transaction['location'] = random.choice(['CN', 'RU', 'NG'])  # High-risk countries

        # Baseline random fraud (0.1-0.3%)
        if not is_fraud and random.random() < 0.002:
            is_fraud = 1
            transaction['amount'] = random.uniform(100, 2000)

        # Ensure final fraud rate stays between 1-2%
        transaction['is_fraud'] = is_fraud if random.random() < 0.985 else 0

        # Validate modified transaction
        if self.validate_transaction(transaction):
            return transaction
        return None

    def delivery_report(self, err, msg):
        """Delivery callback for confirming message delivery"""
        if err is not None:
            logger.error(f"Message delivery failed: {err}")
        else:
            logger.info(f"Message delivered to {msg.topic()} [{msg.partition()}]")

    def send_transaction(self) -> bool:
        """Send a single transaction to Kafka with error handling"""
        try:
            # Generate next transaction 
            transaction = self.generate_transaction()
            if not transaction:
                return False

            # Produce message to Kafka topic
            self.producer.produce(
                self.topic, 
                key=transaction["transaction_id"],
                value=json.dumps(transaction),
                callback=self.delivery_report
            )

            # Flush messages to ensure delivery
            self.producer.poll(0)  # Trigger callbacks
            return True

        except Exception as e:
            logger.error(f"Error producing message: {str(e)}")
            return False

    def run_continuous_production(self, interval: float = 0.0):
        """Run continuous message production with graceful shutdown"""
        self.running = True # Start the production loop
        logger.info("Starting producer for topic %s...", self.topic)

        # Send messages at specified intervals 
        try:
            while self.running:
                if self.send_transaction():
                    time.sleep(interval) # Control message rate
        # after all 
        finally:
            self.shutdown() 

    def shutdown(self, signum=None, frame=None):
        """Graceful shutdown procedure"""
        if self.running:
            logger.info("Initiating shutdown...")
            self.running = False # Stop the production loop
            if self.producer:
                self.producer.flush(timeout=30)  # <-- Ensure flush() is called --> all th einformation are sended before shut down 
                self.producer.close()
            logger.info("Producer stopped")


if __name__ == "__main__":

    # Initiate the Producer 
    producer = TransactionProducer()

    # Start continuous production
    producer.run_continuous_production()