import { useCallback, useEffect, useState } from 'react';
import { ethers } from 'ethers';

const GANACHE_CHAIN_ID = '0x539'; // 1337

export default function useEthereum() {
  const [address, setAddress] = useState('');
  const [balance, setBalance] = useState('0');
  const [chainId, setChainId] = useState('');
  const [signer, setSigner] = useState(null);
  const [error, setError] = useState('');
  const [isConnecting, setIsConnecting] = useState(false);

  const refreshBalance = useCallback(async (nextSigner = signer) => {
    if (!nextSigner) return;
    const rawBalance = await nextSigner.getBalance();
    setBalance(ethers.utils.formatEther(rawBalance));
  }, [signer]);

  const hydrate = useCallback(async (nextSigner) => {
    const account = await nextSigner.getAddress();
    const network = await nextSigner.provider.getNetwork();
    setAddress(account);
    setSigner(nextSigner);
    setChainId(String(network.chainId));
    const rawBalance = await nextSigner.getBalance();
    setBalance(ethers.utils.formatEther(rawBalance));
  }, []);

  const connect = useCallback(async () => {
    if (typeof window === 'undefined' || !window.ethereum) {
      setError('未检测到 MetaMask，请先安装浏览器钱包。');
      return;
    }

    try {
      setIsConnecting(true);
      setError('');
      const provider = new ethers.providers.Web3Provider(window.ethereum, 'any');
      await provider.send('eth_requestAccounts', []);
      await hydrate(provider.getSigner());
    } catch (err) {
      setError(err?.message || 'MetaMask 连接失败');
    } finally {
      setIsConnecting(false);
    }
  }, [hydrate]);

  const switchToGanache = useCallback(async () => {
    if (typeof window === 'undefined' || !window.ethereum) return;
    try {
      await window.ethereum.request({
        method: 'wallet_switchEthereumChain',
        params: [{ chainId: GANACHE_CHAIN_ID }],
      });
    } catch (err) {
      if (err?.code === 4902) {
        await window.ethereum.request({
          method: 'wallet_addEthereumChain',
          params: [
            {
              chainId: GANACHE_CHAIN_ID,
              chainName: 'Ganache Local',
              nativeCurrency: { name: 'Ether', symbol: 'ETH', decimals: 18 },
              rpcUrls: ['http://127.0.0.1:8545'],
            },
          ],
        });
      } else {
        setError(err?.message || '切换网络失败');
      }
    }
  }, []);

  useEffect(() => {
    if (typeof window === 'undefined' || !window.ethereum) return;

    const provider = new ethers.providers.Web3Provider(window.ethereum, 'any');

    provider.listAccounts().then((accounts) => {
      if (accounts.length > 0) hydrate(provider.getSigner()).catch(() => {});
    });

    const onAccountsChanged = (accounts) => {
      if (!accounts.length) {
        setAddress('');
        setBalance('0');
        setSigner(null);
        return;
      }
      hydrate(provider.getSigner()).catch(() => {});
    };

    const onChainChanged = (nextChainId) => {
      setChainId(String(parseInt(nextChainId, 16)));
      provider.getSigner().getBalance().then((raw) => {
        setBalance(ethers.utils.formatEther(raw));
      }).catch(() => {});
    };

    window.ethereum.on('accountsChanged', onAccountsChanged);
    window.ethereum.on('chainChanged', onChainChanged);

    return () => {
      window.ethereum.removeListener('accountsChanged', onAccountsChanged);
      window.ethereum.removeListener('chainChanged', onChainChanged);
    };
  }, [hydrate]);

  return {
    address,
    balance,
    chainId,
    signer,
    error,
    isConnecting,
    connect,
    refreshBalance,
    switchToGanache,
  };
}
