import pika, json
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding

RABBITMQ_HOST = 'localhost'
EXCHANGE = 'promocoes_exchange'

#chaves públicas
with open("keys/gateway_public.pem", "rb") as f:
    gateway_pub = serialization.load_pem_public_key(f.read())

with open("keys/promocao_public.pem", "rb") as f:
    promo_pub = serialization.load_pem_public_key(f.read())

# chave privada do ranking
with open("keys/ranking_private.pem", "rb") as f:
    private_key = serialization.load_pem_private_key(f.read(), None)

def assinar(msg_bytes):
    return private_key.sign(
        msg_bytes,
        padding.PKCS1v15(),
        hashes.SHA256()
    ).hex()

def validar(msg_bytes, sig, key):
    try:
        key.verify(
            bytes.fromhex(sig),
            msg_bytes,
            padding.PKCS1v15(),
            hashes.SHA256()
        )
        return True
    except:
        return False

#armazenamento
votos = {}
promocoes = {}
LIMITE = 3  

connection = pika.BlockingConnection(pika.ConnectionParameters(host=RABBITMQ_HOST))
channel = connection.channel()
channel.exchange_declare(exchange=EXCHANGE, exchange_type='topic')

result = channel.queue_declare('', exclusive=True)
queue = result.method.queue

channel.queue_bind(exchange=EXCHANGE, queue=queue, routing_key="promocao.voto")
channel.queue_bind(exchange=EXCHANGE, queue=queue, routing_key="promocao.publicada")

def callback(ch, method, properties, body):
    env = json.loads(body)
    msg = env["mensagem"]

    #identificar chave correta
    if msg["event"] == "promocao.voto":
        key = gateway_pub
    else:
        key = promo_pub

    if not validar(json.dumps(msg).encode(), env["assinatura"], key):
        print("Assinatura inválida")
        return

    # armazenar promoções
    if msg["event"] == "promocao.publicada":
        data = msg["data"]
        promocoes[data["id"]] = data
        votos[data["id"]] = 0
        print(f"Promoção registrada ID {data['id']}")
        return

    #processar voto
    if msg["event"] == "promocao.voto":
        data = msg["data"]
        pid = data["id"]

        if pid not in votos:
            print("Promoção não encontrada")
            return

        if data["voto"] == "up":
            votos[pid] += 1
        else:
            votos[pid] -= 1

        print(f"ID {pid} → score {votos[pid]}")

        #verificar hot deal
        if votos[pid] >= LIMITE:
            cat = promocoes[pid]["categoria"]

            evento = {
                "event": "promocao.destaque",
                "data": {
                    "id": pid,
                    "categoria": cat
                }
            }

            msg_bytes = json.dumps(evento).encode()

            env_out = {
                "mensagem": evento,
                "assinatura": assinar(msg_bytes)
            }

            channel.basic_publish(
                exchange=EXCHANGE,
                routing_key="promocao.destaque",
                body=json.dumps(env_out)
            )

            print(f"HOT DEAL! ID {pid}")

channel.basic_consume(queue=queue, on_message_callback=callback, auto_ack=True)

print("Ranking Service rodando...")
channel.start_consuming()