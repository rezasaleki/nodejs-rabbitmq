const amqp = require('amqplib');

async function startInventoryConsumer() {
    const connection = await amqp.connect('amqp://localhost');
    const channel = await connection.createChannel();

    const exchange = 'order_exchange';
    const queue = 'inventory_queue';
    const routingKey = 'order.created';

    await channel.assertExchange(exchange, 'topic', { durable: true });
    await channel.assertQueue(queue, { durable: true });
    await channel.bindQueue(queue, exchange, routingKey);

    console.log('[*] Waiting for orders to update inventory ...');

    channel.consume(queue, (msg) => {
        if (msg.content) {
            const order = JSON.parse(msg.content.toString());
            console.log(`[x] Update inventory for order: ${order.id} (items: ${order.items.join(', ')})`);
            channel.ack(msg);
        }
    }, { noAck: false });
}

startInventoryConsumer();