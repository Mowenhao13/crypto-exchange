/** @type {import('next').NextConfig} */
const exchangeInternalURL = (
  process.env.EXCHANGE_INTERNAL_URL || 'http://127.0.0.1:3002'
).replace(/\/$/, '');

const nextConfig = {
  reactStrictMode: true,
  async rewrites() {
    return [
      {
        source: '/exchange-api/:path*',
        destination: `${exchangeInternalURL}/:path*`,
      },
    ];
  },
};

module.exports = nextConfig;
