import pika, json
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding

RABBITMQ_HOST = 'localhost'
EXCHANGE = 'promocoes_exchange'

with open("keys/promocao_public.pem", "rb") as f:
    promo_pub = serialization.load_pem_public_key(f.read())

with open("keys/ranking_public.pem", "rb") as f:
    rank_pub = serialization.load_pem_public_key(f.read())

def validar(msg_bytes, sig, key):
    try:
        key.verify(bytes.fromhex(sig), msg_bytes,
                   padding.PKCS1v15(), hashes.SHA256())
        return True
    except:
        return False

connection = pika.BlockingConnection(pika.ConnectionParameters(host=RABBITMQ_HOST))
channel = connection.channel()
channel.exchange_declare(exchange=EXCHANGE, exchange_type='topic')

result = channel.queue_declare('', exclusive=True)
queue = result.method.queue

channel.queue_bind(exchange=EXCHANGE, queue=queue, routing_key="promocao.publicada")
channel.queue_bind(exchange=EXCHANGE, queue=queue, routing_key="promocao.destaque")

def callback(ch, method, properties, body):
    env = json.loads(body)
    msg = env["mensagem"]

    key = promo_pub if msg["event"]=="promocao.publicada" else rank_pub

    if not validar(json.dumps(msg).encode(), env["assinatura"], key):
        print("inválido")
        return

    cat = msg["data"].get("categoria", "geral")

    texto = f"Promoção em {cat}"
    if msg["event"]=="promocao.destaque":
        texto += "HOT DEAL"

    channel.basic_publish(
        exchange=EXCHANGE,
        routing_key=f"promocao.{cat}",
        body=texto
    )

    print("Notificação enviada")

channel.basic_consume(queue=queue, on_message_callback=callback, auto_ack=True)
print("Notificação rodando...")
channel.start_consuming()