package br.edu.utfpr.td.tsi.ecommerce.entrega.service;

import java.io.IOException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

import com.google.gson.Gson;
import com.rabbitmq.client.Channel;

import br.edu.utfpr.td.tsi.ecommerce.entrega.service.modelo.PedidoProcessamentoPagamento;

@Component
public class Listener {

	private final Publisher publisher;

	public Listener(Publisher publisher) {
		this.publisher = publisher;
	}

	private Logger logger = LoggerFactory.getLogger(Listener.class);

	@RabbitListener(queues = "fila.entrega", ackMode = "MANUAL")
	public void listen(Message message, Channel channel) throws IOException {

        String in = new String(message.getBody());
        PedidoProcessamentoPagamento pedido = new Gson().fromJson(in, PedidoProcessamentoPagamento.class);
        long deliveryTag = message.getMessageProperties().getDeliveryTag();

		try {
			
			if(pedido.getEndereco().equals(null)) {
				logger.error("Erro ao processar entrega, endereço invalido!");
				channel.basicNack(deliveryTag, false, false);
				return;
			}
			
			logger.info("Pedido enviado para entrega!");
			logger.info("Dados da entrega : " + pedido.getEndereco().toString());
			
			publisher.mandarEmail("Dados da entrega : " + pedido.getEndereco().toString());
			channel.basicAck(deliveryTag, false);

		} catch (Exception e) {
			logger.error("Erro ao processar mensagem da fila.entrega");
			logger.error("Motivo: " + e.getMessage());

			channel.basicNack(deliveryTag, false, false);
		}
	}


}
