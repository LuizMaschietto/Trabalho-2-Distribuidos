import pika, json, threading
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding

RABBITMQ_HOST = 'localhost'
EXCHANGE = 'promocoes_exchange'

promocoes = []
contador_id = 1

# chave privada
with open("keys/gateway_private.pem", "rb") as f:
    private_key = serialization.load_pem_private_key(f.read(), None)

def assinar(msg_bytes):
    return private_key.sign(
        msg_bytes,
        padding.PKCS1v15(),
        hashes.SHA256()
    ).hex()

#conexão RabbitMQ
connection = pika.BlockingConnection(pika.ConnectionParameters(host=RABBITMQ_HOST))
channel = connection.channel()
channel.exchange_declare(exchange=EXCHANGE, exchange_type='topic')

#consumir promoções aprovadas
result = channel.queue_declare('', exclusive=True)
queue = result.method.queue

channel.queue_bind(exchange=EXCHANGE, queue=queue, routing_key='promocao.publicada')

def callback(ch, method, properties, body):
    env = json.loads(body)
    data = env["mensagem"]["data"]

    promocoes.append(data)

    print(f"\nPromoção aprovada: ID {data['id']} | {data['nome']} ({data['categoria']})")

channel.basic_consume(queue=queue, on_message_callback=callback, auto_ack=True)

#publicar eventos
def publicar(tipo, data):
    msg = {"event": tipo, "data": data}
    msg_bytes = json.dumps(msg).encode()

    env = {
        "mensagem": msg,
        "assinatura": assinar(msg_bytes)
    }

    channel.basic_publish(
        exchange=EXCHANGE,
        routing_key=tipo,
        body=json.dumps(env)
    )

#menu
def menu():
    global contador_id

    while True:
        print("\n1 - Nova Promoção\n2 - Listar\n3 - Votar\n0 - Sair")
        op = input(">> ")

        if op == "1":
            nome = input("Nome: ")
            cat = input("Categoria: ")

            publicar("promocao.recebida", {
                "id": contador_id,
                "nome": nome,
                "categoria": cat
            })

            print(f"Enviado com ID {contador_id}")
            contador_id += 1

        elif op == "2":
            print("\nPromoções aprovadas:")
            for p in promocoes:
                print(f"ID: {p['id']} | Nome: {p['nome']} | Categoria: {p['categoria']}")

        elif op == "3":
            try:
                i = int(input("ID: "))
                voto = input("up/down: ")

                publicar("promocao.voto", {
                    "id": i,
                    "voto": voto
                })
            except:
                print("Entrada inválida")

        elif op == "0":
            break

#thread de consumo
threading.Thread(target=channel.start_consuming, daemon=True).start()

#iniciar menu
menu()