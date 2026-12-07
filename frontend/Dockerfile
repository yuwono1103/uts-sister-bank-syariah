FROM node:20-alpine
WORKDIR /app
COPY package.json ./
RUN npm install
COPY next.config.mjs ./
COPY src ./src
ARG NEXT_PUBLIC_API_URL=http://100.73.190.30:8088
ENV NEXT_PUBLIC_API_URL=$NEXT_PUBLIC_API_URL
RUN npm run build
EXPOSE 3000
CMD ["npm", "run", "start"]
