@echo off

pushd "%~dp0"

dotnet publish || goto error

echo.
echo.

..\artifacts\publish\DemoTcpServer\release\DemoTcpServer.exe

:error
popd
pause
