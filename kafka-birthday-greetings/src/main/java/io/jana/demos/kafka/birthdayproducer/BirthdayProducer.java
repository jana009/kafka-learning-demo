package io.jana.demos.kafka.birthdayproducer;

import io.jana.demos.kafka.birthdayconsumer.BirthdayConsumer;
import io.jana.demos.pojo.Userdto;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.LocalDate;
import java.util.List;
import java.util.Properties;
import java.util.UUID;


public class BirthdayProducer {
    static final Logger log = LoggerFactory.getLogger(BirthdayProducer.class.getName());


    public static void main(String[] args) {


        Userdto u1 = new Userdto( UUID.randomUUID().toString(),"Jana", LocalDate.of(2025, 10, 9),"jananimurthi09@gmail.com");
        Userdto u2 = new Userdto( UUID.randomUUID().toString(),"Magesh", LocalDate.of(2002, 7, 13),"jananimurthi09@gmail.com");


        List<Userdto> userList = List.of(u1,u2);


        Properties properties = new Properties();

        properties.setProperty("bootstrap.servers","PLAINTEXT://172.31.23.120:9092");
        // properties.setProperty("bootstrap.servers","localhost:9092");
        properties.setProperty("key.serializer", StringSerializer.class.getName());
        properties.setProperty("value.serializer", StringSerializer.class.getName());
        String topic = "birthday-greetings";
        KafkaProducer<String,String> producer = new KafkaProducer(properties);

        try(producer){


            List<Userdto> filteredList = userList.stream().filter(userdto -> userdto.getDob().equals(LocalDate.now())).toList();
            log.info("check the filter list {}",filteredList);
            filteredList.stream().forEach(user -> producer.send(new ProducerRecord<>(topic,user.toString())));
        }


    }


}
