@echo off

pushd "%~dp0"

::..\artifacts\publish\DemoApp\release\DemoApp.exe url=ws://ubuntu-1:8000/rmp count=500
..\artifacts\publish\DemoApp\release\DemoApp.exe host=localhost port=8000 count=500

popd
pause
