//go:build linux

package runtime

import (
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

// OpenPTY 分配一对 Linux 伪终端主从设备（/dev/ptmx 与 /dev/pts/<n>），并按需应用初始窗口尺寸。
// 打开主从端均带 O_NOCTTY|O_CLOEXEC，避免守护进程误将新终端设为自身控制终端或泄漏 fd 给无关子进程；
// 主端额外携带 O_NONBLOCK，确保 Go 1.22 os.NewFile 将 /dev/ptmx 注册进 netpoller（否则 setsid 孙进程
// 持有 slave 时 master.Close() 无法唤醒同步阻塞的 read(2)）；从端必须保持阻塞模式供子进程正常 I/O。
// 初始化 ioctl 直接操作原始 masterFD，避免调用 master.Fd() 将非阻塞主端退回阻塞模式。
// 调用方在子进程启动后必须立即关闭父进程持有的 slave，且运行时调整窗口尺寸应使用 SyscallConn().Control。
func OpenPTY(rows, cols uint16) (master *os.File, slave *os.File, err error) {
	masterFD, err := unix.Open("/dev/ptmx", unix.O_RDWR|unix.O_NOCTTY|unix.O_CLOEXEC|unix.O_NONBLOCK, 0)
	if err != nil {
		return nil, nil, fmt.Errorf("open /dev/ptmx: %w", err)
	}

	// 新分配的 PTY 默认锁定从端；Linux TIOCSPTLCK 要求传入 *int 指针，必须使用 IoctlSetPointerInt，
	// 若误用 IoctlSetInt 会把整数 0 当作 NULL 指针触发 EFAULT（bad address）。
	if err := unix.IoctlSetPointerInt(masterFD, unix.TIOCSPTLCK, 0); err != nil {
		_ = unix.Close(masterFD)
		return nil, nil, fmt.Errorf("unlock pty slave: %w", err)
	}
	slaveNum, err := unix.IoctlGetInt(masterFD, unix.TIOCGPTN)
	if err != nil {
		_ = unix.Close(masterFD)
		return nil, nil, fmt.Errorf("query pty slave index: %w", err)
	}

	slavePath := fmt.Sprintf("/dev/pts/%d", slaveNum)
	// 从端严禁加 O_NONBLOCK：容器内命令按常规阻塞终端语义读写 stdin/stdout/stderr。
	slaveFD, err := unix.Open(slavePath, unix.O_RDWR|unix.O_NOCTTY|unix.O_CLOEXEC, 0)
	if err != nil {
		_ = unix.Close(masterFD)
		return nil, nil, fmt.Errorf("open %s: %w", slavePath, err)
	}

	// 仅在调用方指定了有效尺寸时下发 TIOCSWINSZ，避免将内核默认窗口清零为 0x0。
	if rows > 0 || cols > 0 {
		if err := SetPTYWinsize(uintptr(masterFD), rows, cols); err != nil {
			_ = unix.Close(slaveFD)
			_ = unix.Close(masterFD)
			return nil, nil, fmt.Errorf("set initial pty winsize: %w", err)
		}
	}
	return os.NewFile(uintptr(masterFD), "/dev/ptmx"), os.NewFile(uintptr(slaveFD), slavePath), nil
}

// SetPTYWinsize 通过 TIOCSWINSZ 更新 PTY 终端行列数，内核会同步向从端前台进程组投递 SIGWINCH。
func SetPTYWinsize(fd uintptr, rows, cols uint16) error {
	ws := &unix.Winsize{
		Row: rows,
		Col: cols,
	}
	if err := unix.IoctlSetWinsize(int(fd), unix.TIOCSWINSZ, ws); err != nil {
		return fmt.Errorf("ioctl TIOCSWINSZ: %w", err)
	}
	return nil
}
