#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "MQTTClient.h"

#define ADDRESS   "tcp://broker.freemqtt.com:1883"
#define CLIENTID  "c-test-freemqtt-01"
#define USERNAME  "freemqtt"
#define PASSWORD  "public"
#define TOPIC     "prueba/freemqtt/hola"
#define PAYLOAD   "Hola desde C!"
#define QOS       1
#define TIMEOUT   5000L

int main(void) {
    MQTTClient client;
    MQTTClient_connectOptions conn_opts = MQTTClient_connectOptions_initializer;
    MQTTClient_message pubmsg = MQTTClient_message_initializer;
    MQTTClient_deliveryToken token;
    int rc;

    rc = MQTTClient_create(&client, ADDRESS, CLIENTID, MQTTCLIENT_PERSISTENCE_NONE, NULL);
    if (rc != MQTTCLIENT_SUCCESS) {
        printf("Error al crear el cliente: %d\n", rc);
        return 1;
    }

    conn_opts.keepAliveInterval = 20;
    conn_opts.cleansession = 1;
    conn_opts.username = USERNAME;
    conn_opts.password = PASSWORD;

    if ((rc = MQTTClient_connect(client, &conn_opts)) != MQTTCLIENT_SUCCESS) {
        printf("Error al conectar a FreeMQTT, codigo: %d\n", rc);
        MQTTClient_destroy(&client);
        return 1;
    }
    printf("Conectado correctamente a FreeMQTT\n");

    MQTTClient_subscribe(client, TOPIC, QOS);
    printf("Suscrito al tema: %s\n", TOPIC);

    pubmsg.payload = (void *)PAYLOAD;
    pubmsg.payloadlen = (int)strlen(PAYLOAD);
    pubmsg.qos = QOS;
    pubmsg.retained = 0;

    printf("Enviando mensaje de prueba...\n");
    MQTTClient_publishMessage(client, TOPIC, &pubmsg, &token);
    MQTTClient_waitForCompletion(client, token, TIMEOUT);

    // Espera y recibe el mensaje de vuelta
    char *topicName = NULL;
    int topicLen = 0;
    MQTTClient_message *message = NULL;

    rc = MQTTClient_receive(client, &topicName, &topicLen, &message, TIMEOUT);
    if (message != NULL) {
        printf("Mensaje recibido en [%s]: %.*s\n",
               topicName, message->payloadlen, (char *)message->payload);
        MQTTClient_freeMessage(&message);
        MQTTClient_free(topicName);
    } else {
        printf("No se recibio mensaje (codigo: %d)\n", rc);
    }

    MQTTClient_disconnect(client, 10000);
    MQTTClient_destroy(&client);
    printf("Desconectado.\n");
    return 0;
}
