import json
import pika
import sys
import os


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


class SomaService:
    def __init__(self, host='localhost'):
        self.host = host
        self.connection = get_connection(host)
        self.channel = get_channel(self.connection)
        self.setup_service()

    def setup_service(self):
        """Configura o serviço de soma"""
        # Declara a fila do serviço (durabilidade opcional)
        self.channel.queue_declare(queue='service_soma_queue')

        # Configura QoS para balanceamento
        self.channel.basic_qos(prefetch_count=1)

        # Consome mensagens da fila
        self.channel.basic_consume(
            queue='service_soma_queue',
            on_message_callback=self.process_request,
            auto_ack=False
        )

        print("[*] Serviço de Soma iniciado. Aguardando requisições...")
        print(f"[*] Instância ID: {os.getpid()}")
        print("[*] Para balanceamento, inicie múltiplas instâncias deste serviço")

    def process_request(self, ch, method, props, body):
        """Processa uma requisição de soma"""
        try:
            # Decodifica a mensagem (agora recebe apenas o payload)
            payload = json.loads(body.decode())

            print(f"\n[{os.getpid()}] Serviço Soma - Recebido: {payload}")
            print(f"[{os.getpid()}] Reply to: {props.reply_to}")
            print(f"[{os.getpid()}] Correlation ID: {props.correlation_id}")

            # Valida a entrada
            if not isinstance(payload, list):
                response = {"erro": "Payload deve ser uma lista de números"}
            elif len(payload) == 0:
                response = {"erro": "Lista vazia, não é possível calcular soma"}
            else:
                # Verifica se todos são números
                try:
                    numeros = [float(x) for x in payload]

                    # Calcula a soma
                    soma_total = sum(numeros)

                    response = {
                        "operacao": "soma",
                        "resultado": soma_total,
                        "elementos": len(numeros),
                        "numeros": numeros,
                        "mensagem": f"Soma de {len(numeros)} números calculada",
                        "worker_id": os.getpid(),
                        "instancia": f"worker-soma-{os.getpid()}"
                    }

                    print(f"[{os.getpid()}] Soma calculada: {soma_total}")

                except (ValueError, TypeError):
                    response = {"erro": "Todos os elementos devem ser números válidos"}

            # Envia resposta de volta para o cliente
            if props.reply_to:
                ch.basic_publish(
                    exchange='',
                    routing_key=props.reply_to,
                    properties=pika.BasicProperties(
                        correlation_id=props.correlation_id
                    ),
                    body=json.dumps(response)
                )
                print(f"[{os.getpid()}] ✓ Resposta enviada para o cliente")

            # Confirma processamento
            ch.basic_ack(delivery_tag=method.delivery_tag)

        except json.JSONDecodeError as e:
            print(f"[{os.getpid()}] ❌ Erro no JSON: {e}")
            ch.basic_nack(delivery_tag=method.delivery_tag)
        except Exception as e:
            print(f"[{os.getpid()}] ❌ Erro no serviço de soma: {e}")
            ch.basic_nack(delivery_tag=method.delivery_tag)

    def start(self):
        """Inicia o serviço"""
        try:
            print(f"[{os.getpid()}] ✅ Pressione CTRL+C para encerrar")
            self.channel.start_consuming()
        except KeyboardInterrupt:
            print(f"\n[{os.getpid()}] ⏹️ Serviço de Soma encerrado.")
            self.connection.close()


if __name__ == "__main__":
    print("=" * 60)
    print("SERVIÇO DE SOMA -")
    print("=" * 60)
    service = SomaService()
    service.start()
