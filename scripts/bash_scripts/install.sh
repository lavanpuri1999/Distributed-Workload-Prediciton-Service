#https://computingforgeeks.com/install-latest-python-on-centos-linux/

sudo yum -y install epel-release
sudo yum -y update
sudo yum groupinstall "Development Tools" -y
sudo yum install openssl-devel libffi-devel bzip2-devel -y

# Install Python 3.9
wget https://www.python.org/ftp/python/3.9.6/Python-3.9.6.tgz
tar zxvf Python-3.9.6.tgz
cd Python-3.9.6/ || exit
./configure --enable-optimizations
sudo make altinstall

# Check Python version
python3.9 --version

sudo -H pip3 install -U pipenv
#Add this in the bashrc (when you are a root)
# export PATH=$PATH:/usr/local/go/bin
# export PATH=$PATH:/usr/local/bin