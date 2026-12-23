package main

// jobNice is the Unix niceness of job processes (engines, command jobs and their
// children); on Windows their job object holds them at BELOW_NORMAL priority.
// Jobs still use an idle host fully, but under build load sshd, node control
// requests and other services keep answering. Measured on a 32-core host at load
// 100-120, unprioritised jobs stalled SSH sessions and node listings for minutes.
const jobNice = 10
