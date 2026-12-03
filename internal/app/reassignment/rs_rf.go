// 本文件实现 RF reassignment 计划的确定性副本与日志目录调整。
package reassignment

import (
	"errors"
	"fmt"
	"sort"
)

// OperateTopicRF 保存目标 RF 及其 topic 操作状态。
type OperateTopicRF struct {
	OperateTopic
	NewRF int16
}

// new_plan 校验当前 partition 元数据并生成可重复的 RF 调整计划。
func (rf *OperateTopicRF) new_plan() error {
	if rf.NewRF < 2 {
		return errors.New("new_rf must be at least 2")
	}

	var new_pp PartitionPlan
	pattr := make([]PartitionAttr, 0, len(rf.oldPP.Partitions))
	new_pp.Version = rf.oldPP.Version
	partitions := append([]PartitionAttr(nil), rf.oldPP.Partitions...)
	sort.Slice(partitions, func(i, j int) bool {
		if partitions[i].Topic == partitions[j].Topic {
			return partitions[i].Partition < partitions[j].Partition
		}
		return partitions[i].Topic < partitions[j].Topic
	})
	for _, p := range partitions {
		pa := PartitionAttr{}
		pa.Topic = p.Topic
		pa.Partition = p.Partition
		pa.LogDirs = p.LogDirs
		if len(p.LogDirs) != len(p.Replica) {
			return fmt.Errorf("topic %q partition %d 的 replicas 与 log_dirs 数量不一致", p.Topic, p.Partition)
		}
		gap := int(rf.NewRF) - len(p.Replica)
		//logrus.Debug("gap:", gap)
		if gap < 0 {
			// 缩小
			if int(rf.NewRF) > len(p.Replica) {
				return fmt.Errorf("topic %q partition %d 的副本计划长度无效", p.Topic, p.Partition)
			}
			pa.Replica = append([]int32(nil), p.Replica[:int(rf.NewRF)]...)
			pa.LogDirs = append([]string(nil), p.LogDirs[:int(rf.NewRF)]...)
		} else if gap > 0 {
			// 调大
			left_ava_brokers := []int32{}
			old_brokers := map[int32]bool{}
			for _, r := range p.Replica {
				old_brokers[r] = true
			}
			//logrus.Debug("rf.Brokers:", rf.Brokers)
			//logrus.Debug("old_brokers:", old_brokers)
			for id, _ := range rf.Brokers {
				_, ok := old_brokers[id]
				if !ok {
					left_ava_brokers = append(left_ava_brokers, id)
				}
			}
			sort.Slice(left_ava_brokers, func(i, j int) bool { return left_ava_brokers[i] < left_ava_brokers[j] })
			if len(left_ava_brokers) < gap {
				return fmt.Errorf("topic %q partition %d 需要新增 %d 个副本，但只有 %d 个可用 broker", p.Topic, p.Partition, gap, len(left_ava_brokers))
			}
			new_add_brokers := left_ava_brokers[:gap]
			new_brokers := append([]int32(nil), p.Replica...)
			new_brokers = append(new_brokers, new_add_brokers...)
			pa.Replica = new_brokers

			if len(p.LogDirs) == 0 {
				return fmt.Errorf("topic %q partition %d 没有可沿用的 log_dirs", p.Topic, p.Partition)
			}
			new_log_dirs := append([]string(nil), p.LogDirs...)
			for i := 0; i < gap; i++ {
				new_log_dirs = append(new_log_dirs, p.LogDirs[i%len(p.LogDirs)])
			}
			pa.LogDirs = new_log_dirs

		} else {
			return errors.New("equal, no need adjust replica")
		}
		pattr = append(pattr, pa)
	}
	new_pp.Partitions = pattr
	rf.newPP = new_pp
	return nil
}
