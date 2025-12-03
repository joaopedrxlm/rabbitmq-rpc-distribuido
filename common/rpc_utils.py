import pika

def get_connection(host='localhost'):
    """Estabelece conexão com o RabbitMQ"""
    connection = pika.BlockingConnection(
        pika.ConnectionParameters(host=host)
    )
    return connection

def get_channel(connection):
    """Cria um canal na conexão"""
    channel = connection.channel()
    return channel
