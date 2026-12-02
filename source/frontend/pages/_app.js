import '../styles/globals.css';
import AuthDialog from '../components/AuthDialog';
import { AuthProvider } from '../components/AuthProvider';

export default function App({ Component, pageProps }) {
  return (
    <AuthProvider>
      <Component {...pageProps} />
      <AuthDialog />
    </AuthProvider>
  );
}
