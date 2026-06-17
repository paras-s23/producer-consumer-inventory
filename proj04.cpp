#include <iostream>
#include <fstream>
#include <sstream>
#include <iomanip> // library for formatting purposes
#include <string>
#include <unordered_map> // data structure to use for Inventory
#include <vector> // data structure to use for ordered inventory
#include <pthread.h> // library to create threads
#include <semaphore.h> // library to implement semaphores

using namespace std;

pthread_mutex_t mutex; // create a mutex lock 
sem_t emptySpaces; // create a semaphore for empty spaces
sem_t fullSpaces; // create a semaphore for occupied spaces

// structure to represent a inventory item
struct InventoryItem
{
  double price; // price of the inventory item
  unsigned int quantity; // quantity of the inventory item
  std::string description; // description of the inventory item
};

// structure to represent an order
struct Order
{
  unsigned int cusId; // customer Id
  unsigned int prodId; // product Id
  unsigned int quantity; // quantity of order
  bool isCompleted; // whether or not the order is done processing
};

struct ThreadData
{
  int producerId;  // id for this producer thread
  int totalProducers;  // number of producer threads running
  int bSize; // buffer size
  vector<Order>* buffer; // the buffer
  int *in; // the index of where the next item will be inserted
  int *out; // the index of where the next item will be removed
  int *count; // the amount of items in the buffer currently

  unordered_map<unsigned int, InventoryItem> *inventory; // inventory map that maps prodId to inventory item
  ofstream* logFile; // file to write the transactions tp
};

// puts the order into the buffer
bool putOrder(vector<Order>&buffer ,int &in, int &count, int bSize, const Order& order)
{
  if (count == bSize)
  {
    return false; 
  }

  buffer[in] = order;
  in = (in + 1) % bSize;
  count ++;
  return true;
}

// removes the order from the buffer
bool removeOrder(vector<Order>&buffer ,int &out, int &count, int bSize, Order& order)
{
  if (count == 0)
  {
    return false;
  }

  order = buffer[out];
  out = (out + 1) % bSize;
  count --;
  
  return true;
}

// producer functions
void *producer(void * arg)
{
  ThreadData* data = (ThreadData*)arg;
  string filename = "orders" + to_string(data->producerId);
  ifstream orderFile(filename);

  unsigned int cusId, prodId, quantity;

  // if order file was  ready correctly
  if (orderFile)
  {
    while (orderFile >> cusId >> prodId >> quantity)
    {
      Order order = {cusId, prodId, quantity, false};
    

      sem_wait(&emptySpaces); 

      pthread_mutex_lock(&mutex); // lock because access to critical section is needed

      putOrder(*(data->buffer), *(data->in), *(data->count), data->bSize, order); // put the order into the buffer

      pthread_mutex_unlock(&mutex); // unlock since we are done with the critical section

      sem_post(&fullSpaces);
    }
  }

      Order finishedOrder = {0,0,0, true};

      sem_wait(&emptySpaces); // wait until buffer has at least one empty space
      pthread_mutex_lock(&mutex);

      putOrder(*(data->buffer), *(data->in), *(data->count), data->bSize, finishedOrder);

      pthread_mutex_unlock(&mutex);
      sem_post(&fullSpaces); // signal that the buffer has new item in it now

      delete data; // free the memory
      pthread_exit(NULL); // terminates the thread

      }

      // consumer function
      void *consumer(void *arg)
      {
        ThreadData *data = (ThreadData*)arg;

        int finishedProducers = 0; // amount of producers done

        while (true)
        {
          sem_wait(&fullSpaces); // wait until buffer has at least one filled spot

          pthread_mutex_lock(&mutex); // lock because access to critical section is needed

          Order order;
          removeOrder(*(data->buffer), *(data->out), *(data->count), data->bSize, order); // remove the order from the buffer
          
          pthread_mutex_unlock(&mutex); // unlock since we are done with the critical section

          sem_post(&emptySpaces); // signal that there is one empty slot in buffer now


          // if the order is completed, increase finished producers by 1
          if (order.isCompleted)
          {

            finishedProducers++;
            if (finishedProducers == data->totalProducers)
            {
              break;
            }
          }
          else
          {
            auto &inv = *(data->inventory); // shared invnentory map
            string result; // stores the order transaction
            string description = "Unknown Product";  // if product is not found, it is unknown (default)
            double tAmount = 0.0; // the total transaction amount

            // if product is in the inventory
            if (inv.find(order.prodId) != inv.end())
            {
              InventoryItem &item = inv[order.prodId];
              // store the description
              description = item.description;

              // checking stock availability
              if (item.quantity >= order.quantity)
              {
                item.quantity -= order.quantity;
                tAmount = order.quantity * item.price;
                // mark order as filled
                result = "Filled";
              }
              else
              {
                // mark order as rejected due to not enough stock
                result = "Rejected (not enough stock)";
              }
              }
            // product was not found in the inventory
            else
            {
              result = "Rejected";
            }
            // start writing transactions to the logging file
            if (result == "Rejected") 
            {
              // format for unkown product
                *(data->logFile) << setw(7) << right << order.cusId << " " 
                << setw(6) << right << order.prodId << " " << "Unknown Product\n";
            }
            else
            {
                *(data->logFile) << setw(7) << right << order.cusId << " "
                  << setw(6) << right << order.prodId << " " << setw(20) 
                  << right << description;
                
                //format for filled product
                if (result == "Filled")
                {
                    *(data->logFile) << setw(6) << right << order.quantity << " $"
                    << fixed << setprecision(2) << tAmount << " Filled\n";
                }
                // format for rejected product due to not having enough stock
                else if (result == "Rejected (not enough stock)")
                {
                    *(data->logFile) << setw(6) << right << order.quantity
                        << " Rejected (not enough stock)\n";
                }
            }
          }
        
      }
      pthread_exit(NULL); // terminate thread
    }




// main function
int main(int argc, char* argv[])
{
  int producers = 1; // default producer threads
  int bSize = 10; // default buffer size
  unordered_map<unsigned int, InventoryItem> inventory; // inventory

  int in = 0;  // Index where the next order is going to be inserted by producer
  int out = 0; // index where the next order is going to be removed by consumer
  int count = 0; // number of items in the buffer

  // parsing the command-line arguments
  for (int i = 1; i < argc; i++)
  {
    string arg = argv[i];

    if (arg == "-p" && i + 1 < argc)
    {
      try 
      {
        producers = stoi(argv[++i]); // store the buffer Size
      } 
      catch (...) 
      {
        cerr << "Requires a integer value." << endl;
        return 1;
      }
    }
    else if (arg == "-b" && i + 1 < argc)
    {
      try 
      {
        bSize = stoi(argv[++i]); // store the buffer Size
      } 
      catch (...) 
      {
        cerr << "Requires a integer value." << endl;
        return 1;
      }
    }
    else
    {
      cerr << "Invalid argument" << endl;
      return 1;
    }
  }

  // checking if producers is a valid number or not
  if (producers < 1 || producers > 9)
  {
    cerr << "Producers must be between the range of 1 and 9 inclusively" << endl;
    return 1;
  }

  // checking if buffer size is a valid number or not
  if (bSize < 1 || bSize > 30)
  {
    std::cerr << "Buffer size must be between the range of 1 and 30 inclusively" << endl;
    return 1;
  }
  vector<Order> buffer(bSize);

  sem_init(&emptySpaces,0, bSize); // initialize the semaphore with all empty spaces
  sem_init(&fullSpaces, 0, 0); // initialize the semaphore with no filled spaces
  pthread_mutex_init(&mutex, NULL); // initialize mutex lock

  // Open the old inventory file
  ifstream inventoryFile("inventory.old");

  // Check to see if it was opened
  if (!inventoryFile)
  {
    std::cerr << "Could not open the inventory file" << endl;
    return 1;
  }

  string line; 

  // start reading to the inventory file
  while (getline(inventoryFile, line))
  {
    stringstream curLine(line);

    unsigned int id; 
    double price;
    unsigned int quantity;
    string description;

    // get the id, price, and quantity in the current line
    curLine >> id >> price >> quantity;

    getline(curLine, description);

    size_t start = description.find_first_not_of(" \t");
    if (start != string::npos) 
    {
        description = description.substr(start);
    } 
    else 
    {
      description = "";
    }
    
    // store info in an InventoryItem
    InventoryItem item;
    item.price = price;
    item.quantity = quantity;
    item.description = description;
 
    inventory[id] = item; // store the item in a map
  }

  vector<pthread_t> producerThreads(producers); // create the producer threads
  pthread_t consumerThread; // create the consumer thread

  ofstream logFile("log"); // Open the log file
  if (!logFile)
  {
    cerr << "Could not open the log file" << endl;
    return 1;
  }
  
  // store previous values in the thread data structure
  ThreadData data;
  data.bSize = bSize;
  data.buffer = &buffer;
  data.in = &in;
  data.out = &out;
  data.count = &count;
  data.totalProducers = producers;
  data.inventory = &inventory;
  data.logFile = &logFile;

  // activate the consumer thread
  pthread_create(&consumerThread, NULL, consumer, &data);

  // activate the producer threads
  for (int i = 0; i < producers; i++)
  {
    ThreadData* pData = new ThreadData(data);
    pData->producerId = i + 1;

    pthread_create(&producerThreads[i], NULL, producer, pData);
  }
  
  // wait for the producer to be done
  for (int i = 0; i < producers; i++)
  {
    pthread_join(producerThreads[i], NULL);
  }
  // wait for the consumer to be done
  pthread_join(consumerThread, NULL);

  //  create new inventory
  ofstream newInventory("inventory.new"); 
  // checks to see if new inventory is populated or not 
  if (!newInventory)
  {
    cerr << "Could not open the new inventory" << endl;
    return 1;
  }

  // output the mew inventory
  for (auto const &line : inventory)
  {
    unsigned int id = line.first; // get product id

    const InventoryItem &item = line.second; // get the inventory item
    
    newInventory << id << " " << fixed << setprecision(2) << item.price << " " 
    << item.quantity << " " << item.description << endl;
  };

  // close the files and exit
  logFile.close();
  newInventory.close();
  return 0;
  
};