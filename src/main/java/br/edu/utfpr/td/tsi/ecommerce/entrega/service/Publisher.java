package br.edu.utfpr.td.tsi.ecommerce.entrega.service;

import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Component
public class Publisher {
	
	@Autowired
	private RabbitTemplate rabbitTemplate;
	
	
	public void mandarEmail(String msg) {
		rabbitTemplate.convertAndSend("fila.email", msg);
	}
}
