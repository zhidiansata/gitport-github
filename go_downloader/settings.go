// 配置读取：settings.json 的镜像表、加速片数与默认下载目录；以及 exe 所在目录。
package main

import (
	"encoding/json"
	"go_downloader/internal/engine"
	"os"
	"path/filepath"
)

type settingsFile struct {
	WorkerMirrors []struct {
		URL      string `json:"url"`
		On       *bool  `json:"on"`
		Template string `json:"template"`
		Invalid  bool   `json:"invalid"`
	} `json:"workerMirrors"`
	AccelThreads int    `json:"accelThreads"`
	DownloadPath string `json:"downloadPath"`
}

// Load：读 settings.json（镜像 + 加速片数 + 默认下载目录）；缺省 = 无镜像、加速 32、无默认目录。
func loadSettings(path string) ([]engine.Mirror, int, string) {
	var mirrors []engine.Mirror
	accel := 32
	raw, err := os.ReadFile(path)
	if err != nil {
		return mirrors, accel, ""
	}
	var s settingsFile
	if json.Unmarshal(raw, &s) != nil {
		return mirrors, accel, ""
	}
	for _, m := range s.WorkerMirrors {
		on := true
		if m.On != nil {
			on = *m.On
		}
		mirrors = append(mirrors, engine.Mirror{URL: m.URL, Template: m.Template, On: on, Invalid: m.Invalid})
	}
	if s.AccelThreads > 0 {
		accel = s.AccelThreads
	}
	return mirrors, accel, s.DownloadPath
}

// ExeDir：可执行文件所在目录（临时文件夹/默认配置位置）。
func exeDir() string {
	ex, err := os.Executable()
	if err != nil {
		return "."
	}
	return filepath.Dir(ex)
}
