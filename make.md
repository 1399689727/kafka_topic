

## 编译

export GOOS=linux
export GOARCH=amd64

go build main.go
rm -f kafka_topics
mv main kafka_topics
# scp kafka_topics root@10.9.10.18:/usr/local/kafka_9092/bin/
scp kafka_topics root@172.30.65.37:/data0/scripts/kafka_topics_f/

