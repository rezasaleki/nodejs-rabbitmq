const amqp = require('amqplib');

async function startEmailConsumer() {
    const connection = await amqp.connect(`amqp://localhost`);
    const channel = await connection.createChannel();

    const exchange = 'order_exchange';
    const queue = 'email_queue';
    const routingKey = 'order.created';

    await channel.assertExchange(exchange, 'topic', { durable: true });
    await channel.assertQueue(queue, { durable: true });

    await channel.bindQueue(queue, exchange, routingKey);

    console.log('Waiting for orders to send by email...');

    channel.consume(queue, async (msg) => {
        if (msg.content) {
            const order = JSON.parse(msg.content.toString());
            console.log(`Send confirmation email for order: ${order.id}`);

            await new Promise(resolve => setTimeout(resolve, 2000));

            console.log(`[✓] Order email ${order.id} sent.`);
            channel.ack(msg);
        }
    }, { noAck: false  });
}

startEmailConsumer();