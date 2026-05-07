import pika, json
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding

RABBITMQ_HOST = 'localhost'
EXCHANGE = 'promocoes_exchange'

#chave pública do gateway
with open("keys/gateway_public.pem", "rb") as f:
    gateway_pub = serialization.load_pem_public_key(f.read())

# chave privada do serviço
with open("keys/promocao_private.pem", "rb") as f:
    private_key = serialization.load_pem_private_key(f.read(), None)

def assinar(msg_bytes):
    return private_key.sign(
        msg_bytes,
        padding.PKCS1v15(),
        hashes.SHA256()
    ).hex()

def validar(msg_bytes, sig):
    try:
        gateway_pub.verify(
            bytes.fromhex(sig),
            msg_bytes,
            padding.PKCS1v15(),
            hashes.SHA256()
        )
        return True
    except:
        return False

connection = pika.BlockingConnection(pika.ConnectionParameters(host=RABBITMQ_HOST))
channel = connection.channel()
channel.exchange_declare(exchange=EXCHANGE, exchange_type='topic')

result = channel.queue_declare('', exclusive=True)
queue = result.method.queue

channel.queue_bind(exchange=EXCHANGE, queue=queue, routing_key="promocao.recebida")

def callback(ch, method, properties, body):
    env = json.loads(body)
    msg = env["mensagem"]

    # validar assinatura
    if not validar(json.dumps(msg).encode(), env["assinatura"]):
        print("Assinatura inválida")
        return

    data = msg["data"]

    if "nome" not in data or "categoria" not in data:
        print("Dados inválidos")
        return

    #publicar promoção validada
    novo_evento = {
        "event": "promocao.publicada",
        "data": data  # mantém id, nome, categoria
    }

    msg_bytes = json.dumps(novo_evento).encode()

    env_out = {
        "mensagem": novo_evento,
        "assinatura": assinar(msg_bytes)
    }

    channel.basic_publish(
        exchange=EXCHANGE,
        routing_key="promocao.publicada",
        body=json.dumps(env_out)
    )

    print(f"Promoção publicada: ID {data['id']}")

channel.basic_consume(queue=queue, on_message_callback=callback, auto_ack=True)

print("Promoção Service rodando...")
channel.start_consuming()