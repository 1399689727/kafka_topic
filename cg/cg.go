package cg

import (
	"fmt"
	"github.com/Shopify/sarama"
	"kafka_topic/prettyjson"
	"regexp"
	"sort"
	"strings"
)

type ConsumerGroup struct {
	AllConGroupsMap 	map[string]bool
	AllConGroups 		[]string
	ExistGroups  		[]string
	AD 					sarama.ClusterAdmin
	GD 					map[string]*GroupDescription
	GDShort 			map[string]*GroupDescriptionShort
	isDetail			bool
}


type GroupMemberDescription struct {
	ClientId string
	ClientHost string
}

type GroupDescriptionShort struct {
	GroupId string
	State string
}

type GroupDescription struct {

	GroupId string
	State string
	Members map[string]*GroupMemberDescription
}



func FuzzySearch(in_group []string, AllConGroupsMap map[string]bool) map[string]bool {

	exist_con_groups := map[string]bool{}
	for _, t := range in_group {
		new_input := strings.ReplaceAll(t, "*", "(.*)")
		if len(t) != len(new_input) {
			// Fuzzy
			r, _ := regexp.Compile(new_input)
			for at, _ := range AllConGroupsMap {
				if len(r.FindString(at)) > 0 {
					exist_con_groups[at] = true
				}
			}

		} else {
			if _, ok := AllConGroupsMap[t]; ok {
				exist_con_groups[t] = true
			}
		}
	}
	return exist_con_groups
}

func DescConGroups(in_servers string, in_group string, isDetail bool) error {

	groups := strings.Split(in_group, ",")
	servers := strings.Split(in_servers, ",")
	cg, err := listConsumerGroups(in_servers)

	cg.AD, err = sarama.NewClusterAdmin(servers, nil)
	if err != nil {
		return err
	}
	defer cg.AD.Close()

	exist_con_groups := FuzzySearch(groups, cg.AllConGroupsMap)

	_exist_groups := []string{}
	for cg, _ := range exist_con_groups {
		_exist_groups = append(_exist_groups, cg)
	}
	sort.Strings(_exist_groups)
	cg.ExistGroups = _exist_groups

	//offset, err := cg.AD.ListConsumerGroupOffsets(cg.ExistGroups, map[string][]int32{
	//	topic: {0},
	//})
	gds, err := cg.AD.DescribeConsumerGroups(cg.ExistGroups)
	if err != nil {
		return err
	}
	_gds := map[string]*GroupDescription{}
	_gd_shorts := map[string]*GroupDescriptionShort{}
	for _, gd := range gds {
		_gd := &GroupDescription{}
		gd_short := &GroupDescriptionShort{}
		_gd.GroupId = gd.GroupId
		_gd.State = gd.State
		gd_short.GroupId = gd.GroupId
		gd_short.State = gd.State
		member_map := map[string]*GroupMemberDescription{}
		for key, val := range gd.Members {
			m := &GroupMemberDescription{}
			m.ClientHost = strings.ReplaceAll(val.ClientHost,"/", "")
			m.ClientId = val.ClientId
			member_map[key] = m
		}
		_gd.Members = member_map
		_gds[gd.GroupId] = _gd
		_gd_shorts[gd_short.GroupId] = gd_short
	}

	cg.GD = _gds
	cg.GDShort = _gd_shorts

	f := prettyjson.NewFormatter()
	f.Indent = 0
	f.Newline = ""

	for _, group_id := range cg.ExistGroups {
		s, _ := f.Marshal(cg.GDShort[group_id])
		fmt.Println(string(s))
		if isDetail {
			for _, v := range cg.GD[group_id].Members {
				s, _ := f.Marshal(v)
				fmt.Println(string(s))
			}

		}
	}
	return nil
}

func listConsumerGroups(in_servers string) (*ConsumerGroup, error) {

	var err error
	cg := &ConsumerGroup{}
	servers := strings.Split(in_servers, ",")
	cg.AD, err = sarama.NewClusterAdmin(servers, nil)
	if err != nil {
		return cg,err
	}
	defer cg.AD.Close()

	cg_map, err := cg.AD.ListConsumerGroups()
	if err != nil {
		return cg, err
	}

	//fmt.Println(cg_map)
	cg_slice := []string{}
	_cg_map := map[string]bool{}
	for k, _ := range cg_map {
		//fmt.Println(k)
		cg_slice = append(cg_slice, k)
		_cg_map[k] = true
	}
	cg.AllConGroups = cg_slice
	cg.AllConGroupsMap = _cg_map
	return cg, err

}