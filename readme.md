#  Sistema RPC Distribuído com RabbitMQ

Este projeto implementa um sistema **RPC distribuído** utilizando o **RabbitMQ** como middleware de mensagens.  
O cliente envia requisições e os serviços distribuídos (soma, média e busca) consomem as mensagens, processam e devolvem as respostas.

✔ Arquitetura distribuída  
✔ Balanceamento de carga automático  
✔ RPC completo com filas exclusivas de retorno  
✔ Suporta múltiplas instâncias dos serviços  
✔ Comunicação assíncrona via AMQP  

---

##  Estrutura do Projeto

rabbitmq-rpc-distribuido/
│
├── client/
│ └── rpc_client.py
│
├── services/
│ ├── service_soma.py
│ ├── service_media.py
│ └── service_busca.py
│
├── common/
│ └── (opcional para utilidades)
│
├── requirements.txt
└── README.md



---

## 🧰 Tecnologias Utilizadas

- **Python 3.10+**
- **RabbitMQ** (via biblioteca AMQP `pika`)
- **Mensageria distribuída**
- **Múltiplos workers por serviço**

---

## ⚙️ Instalação

### 1️⃣ Criar e ativar ambiente virtual

```bash
python -m venv venv
Windows


venv\Scripts\activate
Linux/Mac

source venv/bin/activate
2️⃣ Instalar dependências

pip install -r requirements.txt
3️⃣ Iniciar o RabbitMQ
Se estiver usando Docker:


docker run -d --hostname meu-rabbit \
--name rabbitmq \
-p 5672:5672 -p 15672:15672 \
rabbitmq:3-management
Painel web:
👉 http://localhost:15672
Login padrão: guest / guest

🚀 Como Executar o Sistema
1️⃣ Iniciar os serviços (cada terminal separado)
Serviço de Soma

python services/service_soma.py
Serviço de Média

python services/service_media.py
Serviço de Busca

python services/service_busca.py
💡 Para usar mais workers (balanceamento de carga):
Abra outro terminal e execute novamente o mesmo serviço.

2️⃣ Iniciar o Cliente

python client/rpc_client.py
O cliente exibirá:


Serviços disponíveis:
1 - Soma de números
2 - Média de números
3 - Busca em dados
🔄 Como Funciona o RPC
O cliente cria:

Uma fila exclusiva de resposta

Um correlation_id único

Envia o payload para a fila do serviço solicitado
Exemplo:


service_soma_queue
O serviço processa e devolve na fila reply_to com o mesmo correlation_id.

O cliente recebe somente a resposta correspondente, ignorando outras mensagens.

🧪 Exemplo de Execução
Requisição (cliente):

Digite números separados por espaço: 1 2 3
Resposta:

[✓] Somado: 6.0
Worker: 4210
⚖️ Balanceamento de Carga
Todos os serviços usam:


channel.basic_qos(prefetch_count=1)
Isso permite:

Distribuição uniforme das requisições

Cada worker só processa uma requisição por vez

Escalonamento horizontal imediato

📌 Fila utilizada por cada serviço
Serviço	Fila
Soma	service_soma_queue
Média	service_media_queue
Busca	service_busca_queue

🛠️ Requisitos para rodar
Python 3.10+

RabbitMQ rodando localmente

Pacote pika instalado

📄 Licença
Projeto acadêmico. Livre para estudo e modificações.

👤 Autor
João Pedro Lopes
Universidade Federal do Ceará – Campus Itapajé
Projeto de Sistemas Distribuídos
