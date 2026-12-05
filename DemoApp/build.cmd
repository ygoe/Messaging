@echo off

pushd "%~dp0"

dotnet publish || goto error

echo.
echo.

..\artifacts\publish\DemoApp\release\DemoApp.exe

:error
popd
pause
