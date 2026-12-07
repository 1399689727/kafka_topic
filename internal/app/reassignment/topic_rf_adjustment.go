// 本文件实现 RF reassignment 计划的确定性副本与日志目录调整。
package reassignment

import (
	"errors"
	"fmt"
	"sort"
)

// topicRFPlan 保存单个 topic 的目标 RF 和计划状态。
type topicRFPlan struct {
	topicReassignment
	newRF int16
}

// buildTargetPlan 校验当前 partition 元数据并生成可重复的 RF 调整计划。
func (rf *topicRFPlan) buildTargetPlan() error {
	if rf.newRF < 2 {
		return errors.New("target RF must be at least 2")
	}

	var targetPlan reassignmentPlan
	partitionAssignments := make([]partitionAssignment, 0, len(rf.currentPlan.Partitions))
	targetPlan.Version = rf.currentPlan.Version
	partitions := append([]partitionAssignment(nil), rf.currentPlan.Partitions...)
	sort.Slice(partitions, func(i, j int) bool {
		if partitions[i].Topic == partitions[j].Topic {
			return partitions[i].Partition < partitions[j].Partition
		}
		return partitions[i].Topic < partitions[j].Topic
	})
	for _, p := range partitions {
		assignment := partitionAssignment{}
		assignment.Topic = p.Topic
		assignment.Partition = p.Partition
		assignment.LogDirs = p.LogDirs
		if len(p.LogDirs) != len(p.Replica) {
			return fmt.Errorf("topic %q partition %d 的 replicas 与 log_dirs 数量不一致", p.Topic, p.Partition)
		}
		gap := int(rf.newRF) - len(p.Replica)
		//logrus.Debug("gap:", gap)
		if gap < 0 {
			// 缩小
			if int(rf.newRF) > len(p.Replica) {
				return fmt.Errorf("topic %q partition %d 的副本计划长度无效", p.Topic, p.Partition)
			}
			assignment.Replica = append([]int32(nil), p.Replica[:int(rf.newRF)]...)
			assignment.LogDirs = append([]string(nil), p.LogDirs[:int(rf.newRF)]...)
		} else if gap > 0 {
			// 调大
			availableBrokers := []int32{}
			existingBrokers := map[int32]bool{}
			for _, r := range p.Replica {
				existingBrokers[r] = true
			}
			//logrus.Debug("rf.brokers:", rf.brokers)
			//logrus.Debug("existingBrokers:", existingBrokers)
			for id, _ := range rf.brokers {
				_, ok := existingBrokers[id]
				if !ok {
					availableBrokers = append(availableBrokers, id)
				}
			}
			sort.Slice(availableBrokers, func(i, j int) bool { return availableBrokers[i] < availableBrokers[j] })
			if len(availableBrokers) < gap {
				return fmt.Errorf("topic %q partition %d 需要新增 %d 个副本，但只有 %d 个可用 broker", p.Topic, p.Partition, gap, len(availableBrokers))
			}
			newBrokers := availableBrokers[:gap]
			newReplicas := append([]int32(nil), p.Replica...)
			newReplicas = append(newReplicas, newBrokers...)
			assignment.Replica = newReplicas

			if len(p.LogDirs) == 0 {
				return fmt.Errorf("topic %q partition %d 没有可沿用的 log_dirs", p.Topic, p.Partition)
			}
			newLogDirs := append([]string(nil), p.LogDirs...)
			for i := 0; i < gap; i++ {
				newLogDirs = append(newLogDirs, p.LogDirs[i%len(p.LogDirs)])
			}
			assignment.LogDirs = newLogDirs

		} else {
			return errors.New("equal, no need adjust replica")
		}
		partitionAssignments = append(partitionAssignments, assignment)
	}
	targetPlan.Partitions = partitionAssignments
	rf.targetPlan = targetPlan
	return nil
}
