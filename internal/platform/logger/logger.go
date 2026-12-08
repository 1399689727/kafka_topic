// Package logger 初始化 logrus 并提供项目统一的日志级别函数。
package logger

import (
	"github.com/sirupsen/logrus"
	"os"
)

// Log 是一个全局的 logrus.Logger 实例
var Log *logrus.Logger

// 定义ANSI颜色转义序列
const (
	Reset  = "\033[0m"
	Red    = "\033[31m"
	Green  = "\033[32m"
	Yellow = "\033[33m"
	Blue   = "\033[34m"
)

// customFormatter 定义一个按日志级别添加 ANSI 颜色的格式化器。
type customFormatter struct {
	logrus.TextFormatter // 提供基础文本格式化，再由外层按日志级别着色。
}

// Format 根据日志级别设置颜色并格式化日志条目
func (f *customFormatter) Format(entry *logrus.Entry) ([]byte, error) {
	output, err := f.TextFormatter.Format(entry)
	if err != nil {
		return nil, err
	}

	switch entry.Level {
	case logrus.InfoLevel:
		return []byte(Green + string(output) + Reset), nil
	case logrus.WarnLevel:
		return []byte(Yellow + string(output) + Reset), nil
	case logrus.ErrorLevel, logrus.FatalLevel, logrus.PanicLevel:
		return []byte(Red + string(output) + Reset), nil
	default:
		return output, nil
	}
}

// init 将全局 logger 初始化为向标准输出写入的默认实例。
func init() {

	Log = logrus.New()
	// 设置日志输出到终端
	Log.SetOutput(os.Stdout)
	Log.SetLevel(logrus.InfoLevel)
}

// logWithCaller 是一个私有函数，用于记录带有调用者信息的日志
func logWithCaller(level logrus.Level, args ...interface{}) {

	Log.Log(level, args...)
}

// Error 记录错误级别的日志，并带有调用者信息
func Error(args ...interface{}) {
	logWithCaller(logrus.ErrorLevel, args...)
}

// Warn 记录警告级别的日志，并带有调用者信息
func Warn(args ...interface{}) {
	logWithCaller(logrus.WarnLevel, args...)
}

// Info 记录信息级别的日志，并带有调用者信息
func Info(args ...interface{}) {
	logWithCaller(logrus.InfoLevel, args...)
}

// Debug 记录调试级别的日志，并带有调用者信息
func Debug(args ...interface{}) {
	logWithCaller(logrus.DebugLevel, args...)
}
