@echo off

pushd "%~dp0"

..\artifacts\publish\DemoTcpServer\release\DemoTcpServer.exe

popd
pause
