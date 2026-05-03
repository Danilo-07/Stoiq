from stoiq.message import Message
from stoiq.producer import StoiqProducer
from stoiq.worker import RabbitMQWorker

StoiqWorker = RabbitMQWorker

__all__ = ["Message", "RabbitMQWorker", "StoiqProducer", "StoiqWorker"]
