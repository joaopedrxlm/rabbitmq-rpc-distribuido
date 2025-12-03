import json
import pika
import uuid
import time


class RPCClient:
    def __init__(self, host='localhost'):
        self.connection = pika.BlockingConnection(
            pika.ConnectionParameters(host=host)
        )
        self.channel = self.connection.channel()

        # Cria fila temporária para respostas
        result = self.channel.queue_declare(queue='', exclusive=True)
        self.callback_queue = result.method.queue

        # Configura consumo de respostas
        self.channel.basic_consume(
            queue=self.callback_queue,
            on_message_callback=self.on_response,
            auto_ack=True
        )

        self.response = None
        self.corr_id = None
        self.timeout_seconds = 30

    def on_response(self, ch, method, props, body):
        """Processa respostas recebidas"""
        if self.corr_id == props.correlation_id:
            self.response = body.decode()

    def call(self, service, payload):
        """Envia uma requisição RPC diretamente para a fila do serviço"""
        self.response = None
        self.corr_id = str(uuid.uuid4())

        # Mapeamento de serviços para filas
        service_queues = {
            'soma': 'service_soma_queue',
            'media': 'service_media_queue',
            'busca': 'service_busca_queue'
        }

        if service not in service_queues:
            return {"erro": f"Serviço '{service}' não encontrado"}

        target_queue = service_queues[service]

        # Publica diretamente na fila do serviço
        self.channel.basic_publish(
            exchange='',
            routing_key=target_queue,
            properties=pika.BasicProperties(
                reply_to=self.callback_queue,
                correlation_id=self.corr_id
            ),
            body=json.dumps(payload)  # Envia apenas o payload, não precisa de wrapper
        )

        print(f"[*] Enviando para {service} (fila: {target_queue})...")
        print(f"[*] Payload: {payload}")
        print(f"[*] Aguardando resposta (timeout: {self.timeout_seconds}s)...")

        # Aguarda resposta
        start_time = time.time()

        while self.response is None:
            self.connection.process_data_events(time_limit=0.1)

            # Verifica timeout
            if time.time() - start_time > self.timeout_seconds:
                return {
                    "erro": "Timeout - Nenhuma resposta recebida",
                    "servico": service,
                    "tempo_espera": self.timeout_seconds
                }

            time.sleep(0.01)

        # Retorna a resposta parseada
        try:
            return json.loads(self.response)
        except json.JSONDecodeError as e:
            return {
                "erro": "Resposta inválida do servidor",
                "raw_response": self.response,
                "json_error": str(e)
            }

    def close(self):
        """Fecha a conexão"""
        self.connection.close()


def exibir_resultado_soma(resposta):
    """Exibe o resultado do serviço de soma"""
    print(f"\n{'=' * 60}")
    print("RESULTADO DA SOMA")
    print(f"{'=' * 60}")

    if 'erro' in resposta:
        print(f"❌ Erro: {resposta['erro']}")
    else:
        print(f"✅ Operação: {resposta.get('operacao', 'N/A')}")
        print(f"📊 Resultado: {resposta.get('resultado', 'N/A')}")
        print(f"🔢 Quantidade de números: {resposta.get('elementos', 'N/A')}")

        if 'numeros' in resposta:
            print(f"📝 Números somados: {resposta['numeros']}")

        if 'mensagem' in resposta:
            print(f"💬 {resposta['mensagem']}")


def exibir_resultado_media(resposta):
    """Exibe o resultado do serviço de média"""
    print(f"\n{'=' * 60}")
    print("RESULTADO DA MÉDIA")
    print(f"{'=' * 60}")

    if 'erro' in resposta:
        print(f"❌ Erro: {resposta['erro']}")
    else:
        print(f"✅ Operação: {resposta.get('operacao', 'N/A')}")
        print(f"📊 Média: {resposta.get('resultado', 'N/A')}")
        print(f"💰 Soma total: {resposta.get('soma_total', 'N/A')}")
        print(f"🔢 Quantidade: {resposta.get('quantidade', 'N/A')}")

        if 'numeros' in resposta:
            print(f"📝 Números: {resposta['numeros']}")

        if 'mensagem' in resposta:
            print(f"💬 {resposta['mensagem']}")


def exibir_resultado_busca(resposta):
    """Exibe o resultado do serviço de busca"""
    print(f"\n{'=' * 60}")
    print("RESULTADO DA BUSCA")
    print(f"{'=' * 60}")

    if 'erro' in resposta:
        print(f"❌ Erro: {resposta['erro']}")
    else:
        print(f"✅ Operação: {resposta.get('operacao', 'N/A').upper()}")

        if 'termo_buscado' in resposta:
            print(f"🔍 Termo buscado: '{resposta.get('termo_buscado', 'N/A')}'")

        print(f"📊 Total encontrado: {resposta.get('total_encontrado', 0)}")

        if 'mensagem' in resposta:
            print(f"💬 {resposta['mensagem']}")

        # Exibe resultados detalhados
        resultados = resposta.get('resultados', [])
        if resultados:
            print(f"\n📋 RESULTADOS DETALHADOS:")

            for i, item in enumerate(resultados, 1):
                print(f"\n  [{i}]")

                # Formata a exibição baseado no tipo de dado
                if 'nome' in item and 'email' in item:
                    # Usuário
                    print(f"      👤 Nome: {item.get('nome', 'N/A')}")
                    print(f"      📧 Email: {item.get('email', 'N/A')}")
                    print(f"      🏙️ Cidade: {item.get('cidade', 'N/A')}")
                    if 'idade' in item:
                        print(f"      🎂 Idade: {item.get('idade', 'N/A')}")

                elif 'nome' in item and 'preco' in item:
                    # Produto
                    print(f"      🛒 Produto: {item.get('nome', 'N/A')}")
                    print(f"      📦 Categoria: {item.get('categoria', 'N/A')}")
                    print(f"      💰 Preço: R${item.get('preco', 0):.2f}")
                    print(f"      📊 Estoque: {item.get('estoque', 0)} unidades")

                elif 'cliente' in item and 'valor' in item:
                    # Pedido
                    print(f"      📦 Pedido ID: {item.get('id', 'N/A')}")
                    print(f"      👤 Cliente: {item.get('cliente', 'N/A')}")
                    print(f"      💰 Valor: R${item.get('valor', 0):.2f}")
                    print(f"      📋 Status: {item.get('status', 'N/A')}")

                elif isinstance(item, dict):
                    # Item genérico
                    for key, value in item.items():
                        print(f"      {key}: {value}")
        else:
            print("\nℹ️ Nenhum resultado encontrado para esta busca.")

        # Exibe estatísticas por categoria se disponível
        if 'categorias' in resposta:
            print(f"\n📈 ESTATÍSTICAS POR CATEGORIA:")
            cats = resposta['categorias']
            print(f"      👤 Usuários: {cats.get('usuarios', 0)}")
            print(f"      🛒 Produtos: {cats.get('produtos', 0)}")
            print(f"      📦 Pedidos: {cats.get('pedidos', 0)}")


def main():
    print("=" * 60)
    print("CLIENTE RPC - ARQUITETURA SEM SERVIDOR CENTRAL")
    print("=" * 60)

    rpc = RPCClient()

    try:
        while True:
            print(f"\n{'=' * 60}")
            print("MENU PRINCIPAL")
            print(f"{'=' * 60}")
            print("Escolha o serviço desejado:")
            print("1 - Serviço de Soma")
            print("2 - Serviço de Média")
            print("3 - Serviço de Busca")
            print("0 - Sair")
            print(f"{'-' * 60}")

            try:
                opcao = input("Escolha uma opção: ").strip()

                if opcao == "0":
                    print("\n✅ Encerrando cliente...")
                    break

                elif opcao == "1":
                    try:
                        entrada = input("\nDigite números separados por espaço: ").strip()
                        if not entrada:
                            print("❌ Erro: Nenhum número fornecido")
                            continue

                        numeros = [float(x) for x in entrada.split()]
                        resposta = rpc.call("soma", numeros)
                        exibir_resultado_soma(resposta)

                    except ValueError:
                        print("❌ Erro: Digite apenas números válidos separados por espaço")

                elif opcao == "2":
                    try:
                        entrada = input("\nDigite números separados por espaço: ").strip()
                        if not entrada:
                            print("❌ Erro: Nenhum número fornecido")
                            continue

                        numeros = [float(x) for x in entrada.split()]
                        resposta = rpc.call("media", numeros)
                        exibir_resultado_media(resposta)

                    except ValueError:
                        print("❌ Erro: Digite apenas números válidos separados por espaço")

                elif opcao == "3":
                    print(f"\n{'=' * 60}")
                    print("SERVIÇO DE BUSCA")
                    print(f"{'=' * 60}")
                    print("Opções:")
                    print("1 - Buscar por termo (ex: 'joão', 'notebook', etc.)")
                    print("2 - Listar todos os usuários")
                    print("3 - Buscar usuário por ID (ex: 1, 2, 3...)")
                    print("4 - Buscar produto por ID (ex: 101, 102, 103...)")
                    print("0 - Voltar")

                    modo = input("\nEscolha uma opção: ").strip()

                    if modo == "0":
                        continue
                    elif modo == "1":
                        termo = input("\nDigite o termo para busca: ").strip()
                        if not termo:
                            print("❌ Erro: Termo de busca vazio")
                            continue

                        resposta = rpc.call("busca", {"tipo": "geral", "termo": termo})
                        exibir_resultado_busca(resposta)

                    elif modo == "2":
                        resposta = rpc.call("busca", {"tipo": "todos_usuarios"})
                        exibir_resultado_busca(resposta)

                    elif modo == "3":
                        try:
                            usuario_id = int(input("\nDigite o ID do usuário: ").strip())
                            resposta = rpc.call("busca", {"tipo": "usuario_id", "id": usuario_id})
                            exibir_resultado_busca(resposta)
                        except ValueError:
                            print("❌ Erro: ID deve ser um número inteiro")

                    elif modo == "4":
                        try:
                            produto_id = int(input("\nDigite o ID do produto: ").strip())
                            resposta = rpc.call("busca", {"tipo": "produto_id", "id": produto_id})
                            exibir_resultado_busca(resposta)
                        except ValueError:
                            print("❌ Erro: ID deve ser um número inteiro")

                    else:
                        print("❌ Opção inválida!")

                else:
                    print("❌ Opção inválida! Escolha 1, 2, 3 ou 0.")

            except KeyboardInterrupt:
                print("\n\n⏹️ Operação cancelada pelo usuário.")
                break
            except Exception as e:
                print(f"\n❌ Erro inesperado: {e}")

    finally:
        rpc.close()
        print("\n✅ Conexão fechada. Cliente encerrado.")


if __name__ == "__main__":
    main()
