# 构建说明

从仓库根目录构建 Linux amd64 可执行文件：

```sh
GOOS=linux GOARCH=amd64 go build -o kafka_topics ./cmd/kafka-topic
```

构建产物写入当前目录。部署和传输目标由各环境的发布流程配置；本仓库不再在构建说明中固定服务器地址或远程复制命令。
