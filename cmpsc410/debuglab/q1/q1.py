from mrjob.job import MRJob   

class customerorders(MRJob): 
    """ The goal of this mapreduce job is to use the data files in /dataset/orders
    to compute, for every customer id, the country and total quantity of items bought by 
    the customer. So, when the job is finished, each line of the output should contain
    customer id (key) and [country, totalquantity] as the value  """
    def mapper(self,key,line):
        the_list = line.split("\t")
        list_chunk = []
        """cut the line to chuck """
        for chunk in the_list:
            list_chunk.append(chunk)
            """save the list to check the output is right or not."""
        if list_chunk[0] != "CustomerID": 
            if list_chunk[0] !="InvoiceNo":
                """check is or not data"""
                if len(list_chunk) == 2:
                    yield(list_chunk[0],list_chunk[1])
                """the country data"""
                if len(list_chunk) == 5:
                    yield(list_chunk[4],int(list_chunk[2]))
                """the quantity data"""

    def reducer(self,key,value):
        country = ''
        totalquantity = 0
        check_first = 1
        for chunk in value:
            if(check_first == 1):
                if(type(chunk) is str):
                    country = chunk
                    check_first = 0
                    """the first one is the country data"""
            if(check_first == 0):
                if( type(chunk) is int):
                    totalquantity = totalquantity + chunk
        yield(key,[country,totalquantity])

if __name__ == '__main__':
    customerorders.run()  
