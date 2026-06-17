# CSC325 Project 04: Producer Consumer Inventory System

This project implements a multithreaded order-processing simulation using the producer-consumer pattern with pthreads, mutexes, and semaphores.

## What it does

- Loads an inventory from `inventory.old`
- Launches multiple producer threads that read order files such as `orders1`, `orders2`, and so on
- Uses a bounded shared buffer for incoming orders
- Launches a consumer thread that removes orders from the buffer and processes them
- Updates inventory quantities for filled orders
- Rejects orders for unknown products or insufficient stock
- Writes transaction results to `log`
- Writes the final inventory state to `inventory.new`

## Command-line options

- `-p <count>`: number of producer threads
- `-b <size>`: buffer size

## Concurrency model

The program uses:

- `pthread_create`
- `pthread_join`
- a mutex for critical-section protection
- semaphores for empty and full buffer slots

## File

- `proj04.cpp`

## Concepts used

- producer-consumer synchronization
- bounded buffers
- shared-state protection
- threaded file processing
