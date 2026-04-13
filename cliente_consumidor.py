import pika

INTERESSES = ["promocao.livro", "promocao.jogo", "promocao.eletronico"]

connection = pika.BlockingConnection(pika.ConnectionParameters('localhost'))
channel = connection.channel()

channel.exchange_declare(exchange='promocoes_exchange', exchange_type='topic')

result = channel.queue_declare('', exclusive=True)
queue = result.method.queue

for i in INTERESSES:
    channel.queue_bind(exchange='promocoes_exchange', queue=queue, routing_key=i)

def callback(ch, method, properties, body):
    print(f"\n {method.routing_key}: {body.decode()}")

channel.basic_consume(queue=queue, on_message_callback=callback, auto_ack=True)

print("Cliente rodando...")
channel.start_consuming()