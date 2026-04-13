import pika, json
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding

RABBITMQ_HOST = 'localhost'
EXCHANGE = 'promocoes_exchange'
LIMITE = 3

votos = {}

with open("keys/ranking_private.pem", "rb") as f:
    private_key = serialization.load_pem_private_key(f.read(), None)

with open("keys/gateway_public.pem", "rb") as f:
    gateway_pub = serialization.load_pem_public_key(f.read())

def validar(msg_bytes, sig):
    try:
        gateway_pub.verify(bytes.fromhex(sig), msg_bytes,
                           padding.PKCS1v15(), hashes.SHA256())
        return True
    except:
        return False

def assinar(msg_bytes):
    return private_key.sign(
        msg_bytes,
        padding.PKCS1v15(),
        hashes.SHA256()
    ).hex()

connection = pika.BlockingConnection(pika.ConnectionParameters(host=RABBITMQ_HOST))
channel = connection.channel()
channel.exchange_declare(exchange=EXCHANGE, exchange_type='topic')

result = channel.queue_declare('', exclusive=True)
queue = result.method.queue

channel.queue_bind(exchange=EXCHANGE, queue=queue, routing_key='promocao.voto')

def callback(ch, method, properties, body):
    env = json.loads(body)
    msg = env["mensagem"]

    if not validar(json.dumps(msg).encode(), env["assinatura"]):
        print("inválido")
        return

    data = msg["data"]
    pid = data["id"]

    votos[pid] = votos.get(pid, 0) + (1 if data["voto"]=="up" else -1)

    print("Score:", votos[pid])

    if votos[pid] >= LIMITE:
        evento = {
            "event": "promocao.destaque",
            "data": {
                "id": pid,
                "categoria": "livro"  # ou recuperar dinamicamente
            }
        }

        msg_bytes = json.dumps(evento).encode()

        channel.basic_publish(
            exchange=EXCHANGE,
            routing_key="promocao.destaque",
            body=json.dumps({
                "mensagem": evento,
                "assinatura": assinar(msg_bytes)
            })
        )

        print(" HOT DEAL")

channel.basic_consume(queue=queue, on_message_callback=callback, auto_ack=True)
print("Ranking rodando...")
channel.start_consuming()