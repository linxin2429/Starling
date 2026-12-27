/* 在父进程指定的本机端口上运行 Paho Embedded C 客户端。凭据只经标准输入提供。 */
#include <stdio.h>
#include <string.h>
/* 1.1.0 的头文件定义了 MQTTIsConnected，与客户端实现放进同一个编译单元。 */
#include "MQTTClient.c"

static int received;
static char topic[512];

static void on_message(MessageData *data)
{
    const MQTTMessage *msg = data->message;
    const MQTTLenString name = data->topicName->lenstring;
    received = msg->qos == QOS1 && msg->payloadlen == 4 &&
               memcmp(msg->payload, "down", 4) == 0 &&
               name.len == (int)strlen(topic) && memcmp(name.data, topic, name.len) == 0 ? 1 : -1;
}

int main(void)
{
    char id[128], password[512];
    unsigned char rx[4096], tx[4096];
    int port;
    Network network;
    MQTTClient client;
    MQTTPacket_connectData options = MQTTPacket_connectData_initializer;
    setvbuf(stdout, NULL, _IOLBF, 0);
    if (scanf("%d %127s %511s %511s", &port, id, password, topic) != 4)
        return 1;
    NetworkInit(&network);
    if (NetworkConnect(&network, "127.0.0.1", port) != 0)
        return 2;
    MQTTClientInit(&client, &network, 12000, tx, sizeof(tx), rx, sizeof(rx));
    options.MQTTVersion = 4;
    options.cleansession = 1;
    options.keepAliveInterval = 60;
    options.clientID.cstring = id;
    options.username.cstring = id;
    options.password.cstring = password;
    if (MQTTConnect(&client, &options) != SUCCESS)
        return 3;
    if (MQTTSubscribe(&client, topic, QOS1, on_message) != SUCCESS)
        return 4;
    puts("ready");
    /* MQTTYield 与 PUBACK 共用计时器。报文恰在轮询结束时到达会导致确认失败。
       沿用 Paho 等待 SUBACK 的方式，给一条完整下行和确认留出命令超时。 */
    Timer timer;
    TimerInit(&timer);
    TimerCountdownMS(&timer, client.command_timeout_ms);
    if (waitfor(&client, PUBLISH, &timer) != PUBLISH)
        return 5;
    if (received != 1)
        return 6;
    puts("received");
    for (;;) {
        int qos;
        if (scanf("%d", &qos) != 1)
            return 7;
        if (qos < 0)
            break;
        MQTTMessage message = {0};
        message.qos = (enum QoS)qos;
        message.payload = "up";
        message.payloadlen = 2;
        if (MQTTPublish(&client, topic, &message) != SUCCESS)
            return 8;
        puts("published");
    }
    if (MQTTDisconnect(&client) != SUCCESS)
        return 9;
    NetworkDisconnect(&network);
    return 0;
}
