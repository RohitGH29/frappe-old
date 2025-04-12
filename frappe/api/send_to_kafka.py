# apps/frappe/frappe/api/send_to_kafka.py
import frappe
from kafka import KafkaProducer
import json

@frappe.whitelist(allow_guest=True)
def send_to_kafka(email):
    try:
        # Initialize Kafka producer
        producer = KafkaProducer(
            bootstrap_servers='77.37.45.154:29092,45.130.104.65:29092,89.117.151.178:29092',  # Replace with your Kafka broker URL, e.g., 'localhost:9092'
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        
        # Prepare payload
        payload = {"email": email}
        
        # Send to Kafka topic 'Frappe'
        producer.send('Frappe', payload)
        producer.flush()
        
        frappe.msgprint("Email sent to Kafka topic 'Frappe'!")
        return {"status": "success", "message": "Email sent to Kafka"}
    
    except Exception as e:
        frappe.log_error(f"Kafka error: {str(e)}")
        return {"status": "error", "message": f"Failed to send to Kafka: {str(e)}"}
    
    finally:
        producer.close()