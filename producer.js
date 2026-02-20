const amqp = require('amqplib');


async function publishOrder(orderData) {
    try {

        const connection = await amqp.connect('amqp://localhost');
        const channel = await connection.createChannel();

        const exchange = 'order_exchange';
        const routingKey = 'order.created';

        await channel.assertExchange(exchange, 'topic', { durable: true });

        const message = Buffer.from(JSON.stringify(orderData));

        channel.publish(exchange, routingKey, message, { persistent: true });

        console.log(`new order sent !`);

        setInterval(() => {
            connection.close();
        }, 500);

    }catch (err) {
        console.log(err);
    }
}

publishOrder({ id: 'ORD-123', user: 'user@example.com', amount: 1500000, items: ['book', 'mouse'] });