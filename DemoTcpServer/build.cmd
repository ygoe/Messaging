@echo off

dotnet publish

echo.
echo.

bin\Release\net9.0\win-x64\publish\DemoTcpServer.exe

pause
