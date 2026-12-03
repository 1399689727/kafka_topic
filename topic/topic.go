package topic


type PartitionMetadata struct {
	ID				int32
	Leader          int32
	Replicas        []int32
	OfflineReplicas []int32
	NewReplicas     []int32
	Isr             []int32
}

type ShortTopic struct {
	TopicName         string
	NumPartitions     int32
	ReplicationFactor int16
	RetentionMs		  *string
}

type Topic struct {
	ShortTopic
	PMs 			map[int32]*PartitionMetadata
	IsMove			bool
}

type Broker struct {
	BrokerID 	 int32
	Rack string
	Addr string
}