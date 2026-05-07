import pika
import json

INTERESSES = [
    "promocao.livro",
    "promocao.computador",
    "promocao.game"
]

connection = pika.BlockingConnection(
    pika.ConnectionParameters('localhost')
)

channel = connection.channel()

channel.exchange_declare(
    exchange='promocoes_exchange',
    exchange_type='topic'
)

result = channel.queue_declare('', exclusive=True)
queue = result.method.queue

for i in INTERESSES:
    channel.queue_bind(
        exchange='promocoes_exchange',
        queue=queue,
        routing_key=i
    )

def callback(ch, method, properties, body):

    msg = json.loads(body)

    #mensagem final do notification_service
    if "texto" in msg:
        print(f"\n{method.routing_key}: {msg['texto']}")

    #evento interno -> ignora
    else:
        return

channel.basic_consume(
    queue=queue,
    on_message_callback=callback,
    auto_ack=True
)

print("Cliente rodando...")
channel.start_consuming()