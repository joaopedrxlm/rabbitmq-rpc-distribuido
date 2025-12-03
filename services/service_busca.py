import json
import pika
import sys
import os
import re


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


class BuscaService:
    def __init__(self, host='localhost'):
        self.host = host
        self.connection = get_connection(host)
        self.channel = get_channel(self.connection)

        # Inicializa o banco de dados simulado
        self.init_database()
        self.setup_service()

    def init_database(self):
        """Inicializa o banco de dados simulado"""
        self.database = {
            "usuarios": [
                {"id": 1, "nome": "João Silva", "email": "joao@email.com", "cidade": "São Paulo", "idade": 30},
                {"id": 2, "nome": "Maria Santos", "email": "maria@email.com", "cidade": "Rio de Janeiro", "idade": 25},
                {"id": 3, "nome": "Pedro Costa", "email": "pedro@email.com", "cidade": "Belo Horizonte", "idade": 35},
                {"id": 4, "nome": "Ana Oliveira", "email": "ana@email.com", "cidade": "São Paulo", "idade": 28},
                {"id": 5, "nome": "Carlos Lima", "email": "carlos@email.com", "cidade": "Curitiba", "idade": 32},
                {"id": 6, "nome": "Mariana Rocha", "email": "mariana@email.com", "cidade": "Porto Alegre", "idade": 27}
            ],
            "produtos": [
                {"id": 101, "nome": "Notebook Dell", "categoria": "Eletrônicos", "preco": 3500.00, "estoque": 10},
                {"id": 102, "nome": "Mouse Logitech", "categoria": "Acessórios", "preco": 89.90, "estoque": 50},
                {"id": 103, "nome": "Teclado Mecânico", "categoria": "Acessórios", "preco": 299.90, "estoque": 15},
                {"id": 104, "nome": "Monitor 24''", "categoria": "Eletrônicos", "preco": 899.90, "estoque": 8},
                {"id": 105, "nome": "Smartphone Samsung", "categoria": "Eletrônicos", "preco": 1899.90, "estoque": 20}
            ]
        }

    def setup_service(self):
        """Configura o serviço de busca"""
        # Declara a fila do serviço
        self.channel.queue_declare(queue='service_busca_queue')

        # Configura QoS para balanceamento
        self.channel.basic_qos(prefetch_count=1)

        # Consome mensagens da fila
        self.channel.basic_consume(
            queue='service_busca_queue',
            on_message_callback=self.process_request,
            auto_ack=False
        )

        print("[*] Serviço de Busca iniciado. Aguardando requisições...")
        print(f"[*] Instância ID: {os.getpid()}")
        print(f"[*] Dados disponíveis:")
        print(f"    - Usuários: {len(self.database['usuarios'])}")
        print(f"    - Produtos: {len(self.database['produtos'])}")
        print("[*] Para balanceamento, inicie múltiplas instâncias deste serviço")

    def buscar_termo(self, termo, dados):
        """Busca um termo em uma lista de dicionários"""
        resultados = []
        termo_lower = str(termo).lower()

        for item in dados:
            for key, value in item.items():
                if termo_lower in str(value).lower():
                    resultados.append(item)
                    break

        return resultados

    def buscar_usuario_por_id(self, usuario_id):
        """Busca usuário por ID exato"""
        try:
            usuario_id = int(usuario_id)
            for usuario in self.database['usuarios']:
                if usuario['id'] == usuario_id:
                    return usuario
        except ValueError:
            pass
        return None

    def buscar_produto_por_id(self, produto_id):
        """Busca produto por ID exato"""
        try:
            produto_id = int(produto_id)
            for produto in self.database['produtos']:
                if produto['id'] == produto_id:
                    return produto
        except ValueError:
            pass
        return None

    def process_request(self, ch, method, props, body):
        """Processa uma requisição de busca"""
        try:
            # Decodifica a mensagem
            payload = json.loads(body.decode())

            print(f"\n[{os.getpid()}] Serviço Busca - Recebido: {payload}")
            print(f"[{os.getpid()}] Reply to: {props.reply_to}")

            # Processa a requisição baseada no tipo
            if isinstance(payload, dict):
                tipo = payload.get('tipo', 'geral')

                if tipo == 'geral':
                    termo = payload.get('termo', '')
                    resultados = []
                    resultados.extend(self.buscar_termo(termo, self.database['usuarios']))
                    resultados.extend(self.buscar_termo(termo, self.database['produtos']))

                    response = {
                        "operacao": "busca_geral",
                        "resultados": resultados,
                        "total_encontrado": len(resultados),
                        "termo_buscado": termo,
                        "categorias": {
                            "usuarios": len(self.buscar_termo(termo, self.database['usuarios'])),
                            "produtos": len(self.buscar_termo(termo, self.database['produtos']))
                        },
                        "worker_id": os.getpid(),
                        "instancia": f"worker-busca-{os.getpid()}"
                    }

                elif tipo == 'todos_usuarios':
                    response = {
                        "operacao": "lista_usuarios",
                        "resultados": self.database['usuarios'],
                        "total_encontrado": len(self.database['usuarios']),
                        "mensagem": "Lista completa de usuários",
                        "worker_id": os.getpid(),
                        "instancia": f"worker-busca-{os.getpid()}"
                    }

                elif tipo == 'usuario_id':
                    usuario_id = payload.get('id')
                    usuario = self.buscar_usuario_por_id(usuario_id)
                    if usuario:
                        response = {
                            "operacao": "busca_usuario_id",
                            "resultado": usuario,
                            "total_encontrado": 1,
                            "worker_id": os.getpid(),
                            "instancia": f"worker-busca-{os.getpid()}"
                        }
                    else:
                        response = {
                            "operacao": "busca_usuario_id",
                            "resultado": None,
                            "total_encontrado": 0,
                            "mensagem": f"Usuário com ID {usuario_id} não encontrado",
                            "worker_id": os.getpid()
                        }

                elif tipo == 'produto_id':
                    produto_id = payload.get('id')
                    produto = self.buscar_produto_por_id(produto_id)
                    if produto:
                        response = {
                            "operacao": "busca_produto_id",
                            "resultado": produto,
                            "total_encontrado": 1,
                            "worker_id": os.getpid(),
                            "instancia": f"worker-busca-{os.getpid()}"
                        }
                    else:
                        response = {
                            "operacao": "busca_produto_id",
                            "resultado": None,
                            "total_encontrado": 0,
                            "mensagem": f"Produto com ID {produto_id} não encontrado",
                            "worker_id": os.getpid()
                        }

                else:
                    response = {
                        "erro": f"Tipo de busca '{tipo}' não suportado",
                        "tipos_suportados": ["geral", "todos_usuarios", "usuario_id", "produto_id"]
                    }

            else:
                # Se for string simples, faz busca geral
                termo = str(payload)
                resultados = []
                resultados.extend(self.buscar_termo(termo, self.database['usuarios']))
                resultados.extend(self.buscar_termo(termo, self.database['produtos']))

                response = {
                    "operacao": "busca_simples",
                    "resultados": resultados,
                    "total_encontrado": len(resultados),
                    "termo_buscado": termo,
                    "worker_id": os.getpid(),
                    "instancia": f"worker-busca-{os.getpid()}"
                }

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
                print(f"[{os.getpid()}] ✓ Resposta enviada: {response.get('total_encontrado', 0)} resultado(s)")

            # Confirma processamento
            ch.basic_ack(delivery_tag=method.delivery_tag)

        except json.JSONDecodeError as e:
            print(f"[{os.getpid()}] ❌ Erro no JSON: {e}")
            ch.basic_nack(delivery_tag=method.delivery_tag)
        except Exception as e:
            print(f"[{os.getpid()}] ❌ Erro no serviço de busca: {e}")
            ch.basic_nack(delivery_tag=method.delivery_tag)

    def start(self):
        """Inicia o serviço"""
        try:
            print(f"[{os.getpid()}] ✅ Pressione CTRL+C para encerrar")
            self.channel.start_consuming()
        except KeyboardInterrupt:
            print(f"\n[{os.getpid()}] ⏹️ Serviço de Busca encerrado.")
            self.connection.close()


if __name__ == "__main__":
    print("=" * 60)
    print("SERVIÇO DE BUSCA - ")
    print("=" * 60)
    service = BuscaService()
    service.start()
