import pika, json, threading
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding

RABBITMQ_HOST = 'localhost'
EXCHANGE = 'promocoes_exchange'

promocoes = []

# chave privada
with open("keys/gateway_private.pem", "rb") as f:
    private_key = serialization.load_pem_private_key(f.read(), None)

def assinar(msg_bytes):
    return private_key.sign(
        msg_bytes,
        padding.PKCS1v15(),
        hashes.SHA256()
    ).hex()

connection = pika.BlockingConnection(pika.ConnectionParameters(host=RABBITMQ_HOST))
channel = connection.channel()
channel.exchange_declare(exchange=EXCHANGE, exchange_type='topic')

# consumir promocao.publicada
result = channel.queue_declare('', exclusive=True)
queue = result.method.queue

channel.queue_bind(exchange=EXCHANGE, queue=queue, routing_key='promocao.publicada')

def callback(ch, method, properties, body):
    env = json.loads(body)
    promocoes.append(env["mensagem"]["data"])
    print("\n✅ Promoção aprovada:", env["mensagem"]["data"])

channel.basic_consume(queue=queue, on_message_callback=callback, auto_ack=True)

def publicar(tipo, data):
    msg = {"event": tipo, "data": data}
    msg_bytes = json.dumps(msg).encode()

    env = {
        "mensagem": msg,
        "assinatura": assinar(msg_bytes)
    }

    channel.basic_publish(exchange=EXCHANGE, routing_key=tipo, body=json.dumps(env))

def menu():
    while True:
        print("\n1-Nova Promoção\n2-Listar\n3-Votar\n0-Sair")
        op = input(">> ")

        if op == "1":
            nome = input("Nome: ")
            cat = input("Categoria: ")
            publicar("promocao.recebida", {"nome": nome, "categoria": cat})

        elif op == "2":
            print(promocoes)

        elif op == "3":
            i = int(input("ID: "))
            voto = input("up/down: ")
            publicar("promocao.voto", {"id": i, "voto": voto})

threading.Thread(target=channel.start_consuming, daemon=True).start()
menu()